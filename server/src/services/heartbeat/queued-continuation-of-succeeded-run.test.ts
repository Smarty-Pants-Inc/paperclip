import type { Db } from "@paperclipai/db";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, environmentLeases, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { and, eq, ne, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createHeartbeatQueueTestDependencies as callbacks } from "../../__tests__/helpers/heartbeat-queue.js";
import { logger } from "../../middleware/logger.js";
import { ASSIGNED_WORK_CONTINUATION_SOURCE } from "../recovery/assigned-work-sweep.js";
import { recoveryService } from "../recovery/service.js";
import { createHeartbeatQueue } from "./queue.js";

// hq, 2026-12-05 12:25Z: three continuations sat queued for 17 minutes on idle
// agents and a server restart did not start them. Each was a retry of its
// task's last SUCCEEDED run, and that run still held the task's sandbox lease.
// Real PostgreSQL, the real queue, wake admission and stranded-task
// reconciler; only run execution is a stub.
const support = await getEmbeddedPostgresTestSupport();
if (!support.supported) console.warn(`Skipping queued continuation database test: ${support.reason}`);
describe.skipIf(!support.supported)("a queued continuation of a succeeded run", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: Db;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-queued-continuation-of-succeeded-run");
    db = createDb(database.connectionString, { maxConnections: 4 });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await db?.$client.end();
    await database?.cleanup();
  });
  beforeEach(async () => {
    await db.execute(sql`truncate table companies restart identity cascade`);
  });
  afterEach(() => vi.restoreAllMocks());

  // The record from hq, up to the moment before a dispatch pass runs.
  async function queuedContinuationOfSucceededRun() {
    const userId = "queued-continuation-owner";
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: "queued-continuation@paperclip.test",
      createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    const [company] = await db.insert(companies).values({ name: "Load", issuePrefix: "LD" }).returning();
    await db.insert(companyMemberships).values({ companyId: company.id, principalType: "user", principalId: userId,
      status: "active", membershipRole: "operator" });
    await db.update(companies).set({ defaultResponsibleUserId: userId }).where(eq(companies.id, company.id));
    const [agent] = await db.insert(agents).values({ companyId: company.id, name: "TEST ramp F94", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } }).returning();
    // The task stays in progress with no monitor left (the load's end step cleared it).
    const [issue] = await db.insert(issues).values({ companyId: company.id, title: "Ramp task", status: "in_progress",
      assigneeAgentId: agent.id }).returning();
    // The agent's last run on the task: a monitor wake that succeeded 20 minutes ago.
    const finishedAt = new Date(Date.now() - 20 * 60_000);
    const [monitorWake] = await db.insert(agentWakeupRequests).values({ companyId: company.id, agentId: agent.id, source: "automation",
      triggerDetail: "system", reason: "issue_monitor_due", status: "completed", requestedByActorType: "system",
      requestedByActorId: "heartbeat_scheduler", payload: { issueId: issue.id }, finishedAt }).returning();
    const [succeeded] = await db.insert(heartbeatRuns).values({ companyId: company.id, agentId: agent.id, status: "succeeded",
      livenessState: "advanced", invocationSource: "automation", triggerDetail: "system", wakeupRequestId: monitorWake.id,
      runtimeMode: "native", nativeIssueId: issue.id, issueId: issue.id, responsibleUserId: userId,
      createdAt: new Date(finishedAt.getTime() - 60_000), startedAt: new Date(finishedAt.getTime() - 50_000), finishedAt,
      contextSnapshot: { issueId: issue.id, taskId: issue.id, wakeReason: "issue_monitor_due" } }).returning();
    await db.update(agentWakeupRequests).set({ runId: succeeded.id }).where(eq(agentWakeupRequests.id, monitorWake.id));
    // Its sandbox lease is still held: under a reuse policy the task's next run takes the box over.
    const [lease] = await db.insert(environmentLeases).values({ companyId: company.id, issueId: issue.id, heartbeatRunId: succeeded.id,
      provider: "boat", providerLeaseId: "bx_ramp_f94", status: "active", leasePolicy: "reuse_by_environment" }).returning();

    const queueDependencies = () => {
      const created = callbacks(db);
      created.getAgent.mockResolvedValue(agent);
      created.instanceSettings.getExperimental.mockResolvedValue({} as Awaited<ReturnType<typeof created.instanceSettings.getExperimental>>);
      return created;
    };
    const deps = queueDependencies();
    const queue = createHeartbeatQueue(db, deps);
    const recovery = recoveryService(db, { enqueueWakeup: queue.enqueueWakeup, scheduleRecoveryRetry: async () => null } as
      unknown as Parameters<typeof recoveryService>[1]);

    // Both recovery lanes found the task with no pending path in the same second, before a dispatch pass ran.
    deps.canStartNewExternalBotWork.mockResolvedValue(false);
    expect(await recovery.reconcileStrandedAssignedIssues({ companyId: company.id, issueId: issue.id, skipRelatedRecovery: true }))
      .toMatchObject({ continuationRequeued: 1 });
    // The assigned-work sweep's wake, as assigned-work-sweep.ts sends it for a no_pending_path task.
    await queue.enqueueWakeup(agent.id, {
      source: "automation", triggerDetail: "system", reason: "issue_continuation_needed",
      payload: { issueId: issue.id, mutation: "assigned_work_invariant" },
      requestedByActorType: "system", requestedByActorId: null,
      contextSnapshot: { issueId: issue.id, taskId: issue.id, wakeReason: "issue_continuation_needed",
        source: ASSIGNED_WORK_CONTINUATION_SOURCE, assignedWorkViolation: "no_pending_path", previousRunId: succeeded.id },
    });
    await Promise.allSettled([...deps.activeRunExecutionPromises]);

    // The record from hq: one queued run, a retry of the succeeded run, its context from the sweep, the second wake coalesced.
    const continuationRun = async () => (await db.select().from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.agentId, agent.id), ne(heartbeatRuns.id, succeeded.id))))[0]!;
    const queued = await continuationRun();
    expect(queued).toMatchObject({ status: "queued", retryOfRunId: succeeded.id, startedAt: null,
      contextSnapshot: { source: ASSIGNED_WORK_CONTINUATION_SOURCE, wakeReason: "issue_continuation_needed",
        assignedWorkViolation: "no_pending_path" } });
    expect((await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.runId, queued.id)))
      .map(wake => `${wake.status}:${wake.reason}`).sort())
      .toEqual(["coalesced:issue_execution_same_name", "queued:issue_continuation_needed"]);

    // The agent is idle from here on. A pass dispatches, then reads the continuation's status.
    deps.canStartNewExternalBotWork.mockResolvedValue(true);
    const seen: string[] = [];
    const pass = async (dispatch: () => Promise<unknown>) => {
      await dispatch();
      await Promise.allSettled([...deps.activeRunExecutionPromises]);
      seen.push((await continuationRun()).status);
    };
    return { company, agent, issue, succeeded, lease, queued, deps, queue, queueDependencies, seen, pass };
  }

  // "active" is the lease hq had. "retained" is the same held box after a stop-and-retain that recorded no cleanup.
  it.each(["active", "retained"] as const)("starts although the succeeded run it continues still holds the task's sandbox lease (%s), on the first pass and after a restart", async (held) => {
    const { company, agent, issue, succeeded, lease, queued, deps, queue, queueDependencies, seen, pass } = await queuedContinuationOfSucceededRun();
    await db.update(environmentLeases).set({ status: held }).where(eq(environmentLeases.id, lease.id));
    // Dispatch: the first pass, a later pass, then a restarted server's startup passes.
    await pass(() => queue.startNextQueuedRunForAgent(agent.id));
    await pass(() => queue.resumeQueuedRunsAfterDrain({ companyId: company.id }));
    const restartedDeps = queueDependencies();
    const restarted = createHeartbeatQueue(db, restartedDeps);
    await pass(async () => {
      await restarted.resumeFreshQueuedRunsAtStartup();
      await restarted.resumeQueuedRunsAfterDrain();
      await Promise.allSettled([...restartedDeps.activeRunExecutionPromises]);
    });

    expect(seen).toEqual(["running", "running", "running"]);
    expect(deps.executeRun.mock.calls.map(([runId]) => runId)).toEqual([queued.id]);
    expect(restartedDeps.executeRun).not.toHaveBeenCalled();
    expect((await db.select().from(issues).where(eq(issues.id, issue.id)))[0].executionRunId).toBe(queued.id);
    // The succeeded run's lease is untouched: the run's own start takes the box over.
    expect((await db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, succeeded.id)))[0])
      .toMatchObject({ status: held, releasedAt: null });
  }, 120_000);

  // Only the merely held reusable lease is left out of the wait. What the
  // succeeded run still has to finish or clean up holds its continuation, and
  // the continuation starts on the first pass after that is settled.
  type Seeded = Awaited<ReturnType<typeof queuedContinuationOfSucceededRun>>;
  const ownLease = (f: Seeded) => eq(environmentLeases.id, f.lease.id);
  const ownRun = (f: Seeded) => eq(heartbeatRuns.id, f.succeeded.id);
  it.each<[string, { hold: (f: Seeded) => Promise<unknown>; settle: (f: Seeded) => Promise<unknown> }]>([
    ["is still the finalization owner of its workspace", {
      hold: f => db.update(heartbeatRuns).set({ runnerProfileJson: { nativeWorkspaceFinalizationOwner: { token: "finalizer-1" } } }).where(ownRun(f)),
      settle: f => db.update(heartbeatRuns).set({ runnerProfileJson: {} }).where(ownRun(f)),
    }],
    ["has an open finalization row", {
      hold: f => db.insert(nativeRunFinalizations).values({ companyId: f.company.id, issueId: f.issue.id, runId: f.succeeded.id, phase: "observed" }),
      settle: f => db.update(nativeRunFinalizations).set({ phase: "committed" }).where(eq(nativeRunFinalizations.runId, f.succeeded.id)),
    }],
    ["has a committed finalization row that a finalizer still owns", {
      hold: f => db.insert(nativeRunFinalizations).values({ companyId: f.company.id, issueId: f.issue.id, runId: f.succeeded.id,
        phase: "committed", leaseOwner: "native-cleanup:1" }),
      settle: f => db.update(nativeRunFinalizations).set({ leaseOwner: null }).where(eq(nativeRunFinalizations.runId, f.succeeded.id)),
    }],
    ["has its lease in pending_cleanup with a failed cleanup", {
      hold: f => db.update(environmentLeases).set({ status: "pending_cleanup", cleanupStatus: "failed" }).where(ownLease(f)),
      settle: f => db.update(environmentLeases).set({ status: "released", cleanupStatus: "success", releasedAt: new Date() }).where(ownLease(f)),
    }],
    ["has a failed cleanup on the lease it retains", {
      hold: f => db.update(environmentLeases).set({ status: "retained", cleanupStatus: "failed" }).where(ownLease(f)),
      settle: f => db.update(environmentLeases).set({ cleanupStatus: "success" }).where(ownLease(f)),
    }],
    ["has a cleanup in flight on its reuse lease", {
      hold: f => db.update(environmentLeases).set({ metadata: { pendingCleanupInFlight: true } }).where(ownLease(f)),
      settle: f => db.update(environmentLeases).set({ metadata: { pendingCleanupInFlight: false } }).where(ownLease(f)),
    }],
  ])("stays queued while the succeeded run it continues %s, and starts once that is settled", async (_name, { hold, settle }) => {
    const f = await queuedContinuationOfSucceededRun();
    const info = vi.spyOn(logger, "info");
    await hold(f);
    await f.pass(() => f.queue.startNextQueuedRunForAgent(f.agent.id));
    await f.pass(() => f.queue.resumeQueuedRunsAfterDrain({ companyId: f.company.id }));
    expect(f.seen).toEqual(["queued", "queued"]);
    expect(f.deps.executeRun).not.toHaveBeenCalled();
    // The claim declined it, for this source's cleanup, and for nothing else.
    const declines = info.mock.calls.map(([fields]) => fields as unknown as Record<string, unknown>)
      .filter(fields => fields?.runId === f.queued.id && typeof fields.reason === "string");
    expect(declines.length).toBeGreaterThan(0);
    expect(new Set(declines.map(fields => `${fields.reason}:${fields.predecessorRunId}`)))
      .toEqual(new Set([`predecessor_cleanup_pending:${f.succeeded.id}`]));

    await settle(f);
    await f.pass(() => f.queue.startNextQueuedRunForAgent(f.agent.id));
    expect(f.seen).toEqual(["queued", "queued", "running"]);
    expect(f.deps.executeRun.mock.calls.map(([runId]) => runId)).toEqual([f.queued.id]);
    expect((await db.select().from(issues).where(eq(issues.id, f.issue.id)))[0].executionRunId).toBe(f.queued.id);
  }, 120_000);
});
