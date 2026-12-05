import type { Db } from "@paperclipai/db";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, environmentLeases, heartbeatRuns, issues } from "@paperclipai/db";
import { and, eq, ne, sql } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createHeartbeatQueueTestDependencies as callbacks } from "../../__tests__/helpers/heartbeat-queue.js";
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

  it("starts although the succeeded run it continues still holds the task's sandbox lease, on the first pass and after a restart", async () => {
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
    await db.insert(environmentLeases).values({ companyId: company.id, issueId: issue.id, heartbeatRunId: succeeded.id,
      provider: "boat", providerLeaseId: "bx_ramp_f94", status: "active", leasePolicy: "reuse_by_environment" });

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

    // The agent is idle. Dispatch: the first pass, a later pass, then a restarted server's startup passes.
    deps.canStartNewExternalBotWork.mockResolvedValue(true);
    const seen: string[] = [];
    const pass = async (dispatch: () => Promise<unknown>) => {
      await dispatch();
      await Promise.allSettled([...deps.activeRunExecutionPromises]);
      seen.push((await continuationRun()).status);
    };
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
      .toMatchObject({ status: "active", releasedAt: null });
  }, 120_000);
});
