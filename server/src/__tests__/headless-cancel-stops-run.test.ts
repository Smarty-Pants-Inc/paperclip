import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, companies, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { errorHandler } from "../middleware/error-handler.js";
import { headlessQueuesEventsRoutes } from "../routes/headless-queues-events.js";
import { heartbeatService } from "../services/heartbeat.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

vi.hoisted(() => {
  process.env.PAPERCLIP_HOME = "/tmp/paperclip-test-home-headless-cancel";
  process.env.PAPERCLIP_INSTANCE_ID = "vitest-headless-cancel";
  process.env.PAPERCLIP_LOG_DIR = "/tmp/paperclip-test-home-headless-cancel/logs";
  process.env.PAPERCLIP_IN_WORKTREE = "false";
});

const support = await getEmbeddedPostgresTestSupport();

// A parent agent cancels its child task with the task tool while the child's run is live. The task must stop
// that run and release the task's execution lock. Before, the force cancel set the task to cancelled and dropped
// its run binding only: the run went on to finish, and the task's lock stayed set.
(support.supported ? describe : describe.skip)("headless force cancel of a task with a live run", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-headless-cancel-");
    db = createDb(temporary.connectionString, { maxConnections: 4 });
  }, 60_000);
  afterAll(async () => { await heartbeatService(db).drainActiveRunExecutions(); await temporary?.cleanup(); });

  it("cancels the task's live run and releases the task's execution lock", async () => {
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
    await db.update(issues).set({ executionRunId: childRun!.id, checkoutRunId: childRun!.id, executionLockedAt: startedAt })
      .where(eq(issues.id, child!.id));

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

    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, childRun!.id));
    expect(run).toMatchObject({ status: "cancelled", errorCode: "issue_cancelled" });
    const [task] = await db.select().from(issues).where(eq(issues.id, child!.id));
    expect(task).toMatchObject({ status: "cancelled", executionRunId: null, checkoutRunId: null, executionLockedAt: null });
  }, 60_000);
});
