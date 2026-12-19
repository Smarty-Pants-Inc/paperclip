import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { activityLog, agents, agentWakeupRequests, companies, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { errorHandler } from "../middleware/error-handler.js";
import { headlessQueuesEventsRoutes } from "../routes/headless-queues-events.js";
import { heartbeatService } from "../services/heartbeat.js";
import { generateClaimToken, hashClaimToken } from "../services/headless-task-queue.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

vi.hoisted(() => {
  process.env.PAPERCLIP_HOME = "/tmp/paperclip-test-home-headless-cancel";
  process.env.PAPERCLIP_INSTANCE_ID = "vitest-headless-cancel";
  process.env.PAPERCLIP_LOG_DIR = "/tmp/paperclip-test-home-headless-cancel/logs";
  process.env.PAPERCLIP_IN_WORKTREE = "false";
});

const support = await getEmbeddedPostgresTestSupport();

// A parent agent cancels its child task through the task API while the child's run is live. The task must stop
// that run and release the task's execution lock. Before, the cancel set the task to cancelled and dropped its run
// binding only: the run went on to finish, and the task's lock stayed set.
(support.supported ? describe : describe.skip)("task API cancel of a task with a live run", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-headless-cancel-");
    db = createDb(temporary.connectionString, { maxConnections: 4 });
  }, 60_000);
  afterAll(async () => { await heartbeatService(db).drainActiveRunExecutions(); await temporary?.cleanup(); });

  // "force": the parent cancels a task that has a live run. "lease_holder": the claim's holder cancels with its
  // claim token and no force; that path also drops the run binding.
  it.each(["force", "lease_holder"] as const)("stops the task's live run and releases its lock (%s)", async mode => {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Headless cancel", issuePrefix: `H${companyId.slice(0, 6)}` });
    const [parentAgent] = await db.insert(agents).values({ companyId, name: "Parent", role: "engineer", adapterType: "process",
      status: "active" }).returning();
    const [childAgent] = await db.insert(agents).values({ companyId, name: "Child worker", role: "engineer", adapterType: "process",
      status: "active", reportsTo: parentAgent!.id }).returning();
    const [parentIssue] = await db.insert(issues).values({ companyId, title: "Parent task", status: "in_progress",
      assigneeAgentId: parentAgent!.id }).returning();
    const [child] = await db.insert(issues).values({ companyId, title: "Duplicate child", status: "in_progress",
      parentId: parentIssue!.id, createdByAgentId: parentAgent!.id, assigneeAgentId: childAgent!.id }).returning();
    const startedAt = new Date(Date.now() - 60_000);
    const [childRun] = await db.insert(heartbeatRuns).values({ companyId, agentId: childAgent!.id, issueId: child!.id,
      status: "running", invocationSource: "assignment", triggerDetail: "system", startedAt,
      contextSnapshot: { issueId: child!.id, wakeReason: "issue_assigned" } }).returning();
    const claimToken = generateClaimToken();
    await db.update(issues).set({ executionRunId: childRun!.id, checkoutRunId: childRun!.id, executionLockedAt: startedAt,
      executionAgentNameKey: "child worker",
      ...(mode === "lease_holder" ? { claimTokenHash: hashClaimToken(claimToken), claimHolderAgentId: parentAgent!.id,
        claimLeasedAt: startedAt, claimLeaseExpiresAt: new Date(Date.now() + 10 * 60_000) } : {}) })
      .where(eq(issues.id, child!.id));
    // Work queued behind the live run, as a person's comment would leave it.
    const [queuedWake] = await db.insert(agentWakeupRequests).values({ companyId, agentId: childAgent!.id, source: "automation",
      triggerDetail: "system", reason: "issue_commented", status: "deferred_issue_execution",
      payload: { issueId: child!.id, _paperclipWakeContext: { issueId: child!.id, taskId: child!.id, wakeReason: "issue_commented" } },
    }).returning();

    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "agent", agentId: parentAgent!.id, companyId, source: "agent_key" };
      next();
    });
    app.use("/api", headlessQueuesEventsRoutes(db, { heartbeat: heartbeatService(db) }));
    app.use(errorHandler);

    const call = request(app).post(`/api/issues/${child!.id}/cancel`);
    const response = mode === "force"
      ? await call.send({ force: true, reason: "Duplicate" })
      : await call.set("x-paperclip-claim-token", claimToken).send({ reason: "Duplicate" });
    expect(response.status, JSON.stringify(response.body)).toBe(200);

    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, childRun!.id));
    expect(run).toMatchObject({ status: "cancelled", errorCode: "issue_cancelled" });
    expect(run!.resultJson).toMatchObject({ cancelledByActorType: "agent", cancelledByAgentId: parentAgent!.id });
    const [task] = await db.select().from(issues).where(eq(issues.id, child!.id));
    expect(task).toMatchObject({ status: "cancelled", executionRunId: null, checkoutRunId: null,
      executionLockedAt: null, executionAgentNameKey: null });
    const cancelled = await db.select({ action: activityLog.action }).from(activityLog).where(and(
      eq(activityLog.companyId, companyId), eq(activityLog.entityId, childRun!.id)));
    expect(cancelled.map(row => row.action)).toContain("heartbeat.cancelled");
    // The queued work does not start a fresh run on the cancelled task.
    await heartbeatService(db).resumeDeferredExecutionReceipts({ companyId, requestId: queuedWake!.id });
    const runs = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.issueId, child!.id));
    expect(runs.map(row => row.id)).toEqual([childRun!.id]);
    const [wakeAfter] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, queuedWake!.id));
    expect(wakeAfter!.runId).toBeNull();
  }, 60_000);

  // A task's binding names the run that checked it out. When a parent's run checked out its child, cancelling the
  // child must not stop the parent's run, which is working the parent task.
  it("leaves a run that is working another task running", async () => {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Headless cancel", issuePrefix: `G${companyId.slice(0, 6)}` });
    const [parentAgent] = await db.insert(agents).values({ companyId, name: "Parent", role: "engineer", adapterType: "process",
      status: "active" }).returning();
    const [childAgent] = await db.insert(agents).values({ companyId, name: "Child worker", role: "engineer", adapterType: "process",
      status: "active", reportsTo: parentAgent!.id }).returning();
    const [parentIssue] = await db.insert(issues).values({ companyId, title: "Parent task", status: "in_progress",
      assigneeAgentId: parentAgent!.id }).returning();
    const startedAt = new Date(Date.now() - 60_000);
    const [parentRun] = await db.insert(heartbeatRuns).values({ companyId, agentId: parentAgent!.id, issueId: parentIssue!.id,
      status: "running", invocationSource: "assignment", triggerDetail: "system", startedAt,
      contextSnapshot: { issueId: parentIssue!.id, wakeReason: "issue_assigned" } }).returning();
    await db.update(issues).set({ executionRunId: parentRun!.id, executionLockedAt: startedAt }).where(eq(issues.id, parentIssue!.id));
    // The parent's run checked out the child, so the child's binding names the parent's run.
    const [child] = await db.insert(issues).values({ companyId, title: "Duplicate child", status: "in_progress",
      parentId: parentIssue!.id, createdByAgentId: parentAgent!.id, assigneeAgentId: childAgent!.id,
      executionRunId: parentRun!.id, checkoutRunId: parentRun!.id, executionLockedAt: startedAt }).returning();

    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "agent", agentId: parentAgent!.id, companyId, source: "agent_key" };
      next();
    });
    app.use("/api", headlessQueuesEventsRoutes(db, { heartbeat: heartbeatService(db) }));
    app.use(errorHandler);

    const response = await request(app).post(`/api/issues/${child!.id}/cancel`).send({ force: true, reason: "Duplicate" });
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, parentRun!.id));
    expect(run).toMatchObject({ status: "running", errorCode: null });
    const [task] = await db.select().from(issues).where(eq(issues.id, child!.id));
    expect(task).toMatchObject({ status: "cancelled", executionRunId: null, checkoutRunId: null, executionLockedAt: null });
  }, 60_000);
});
