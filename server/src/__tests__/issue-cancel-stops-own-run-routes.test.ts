import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();

// A parent agent cancels a duplicate child task while the child's agent works on two child tasks at once. The
// cancelled task did not name its live run (no executionRunId), and the route looked only at the agent's newest
// running run, which belonged to the sibling. The cancelled task's run went on to succeed, and its lock stayed set.
(support.supported ? describe : describe.skip)("cancelling a task stops that task's own run", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-cancel-own-run-");
    db = createDb(temporary.connectionString, { maxConnections: 4 });
  }, 60_000);
  afterAll(async () => { await temporary?.cleanup(); });

  async function fixture(canceller: "person" | "parent_agent") {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Cancel own run", issuePrefix: `C${companyId.slice(0, 6)}` });
    const [parentAgent] = await db.insert(agents).values({ companyId, name: "Parent", role: "engineer", adapterType: "process",
      status: "active" }).returning();
    // The parent manages the child's agent, so it may change the child's task while that agent's run holds it.
    const [childAgent] = await db.insert(agents).values({ companyId, name: "Child worker", role: "engineer", adapterType: "process",
      status: "active", reportsTo: parentAgent!.id, runtimeConfig: { heartbeat: { maxConcurrentRuns: 2 } } }).returning();
    const [parentIssue] = await db.insert(issues).values({ companyId, title: "Parent task", status: "in_progress",
      assigneeAgentId: parentAgent!.id }).returning();
    const [parentRun] = await db.insert(heartbeatRuns).values({ companyId, agentId: parentAgent!.id, issueId: parentIssue!.id,
      status: "running", invocationSource: "automation", triggerDetail: "system", startedAt: new Date(),
      contextSnapshot: { issueId: parentIssue!.id } }).returning();
    const started = Date.now() - 60_000;
    const [duplicate] = await db.insert(issues).values({ companyId, title: "Duplicate child", status: "in_progress",
      parentId: parentIssue!.id, createdByAgentId: parentAgent!.id, assigneeAgentId: childAgent!.id,
      // As observed: the lock is set, but the task does not name its live run.
      executionRunId: null, executionLockedAt: new Date(started) }).returning();
    const [sibling] = await db.insert(issues).values({ companyId, title: "Sibling child", status: "in_progress",
      parentId: parentIssue!.id, createdByAgentId: parentAgent!.id, assigneeAgentId: childAgent!.id }).returning();
    const [duplicateRun] = await db.insert(heartbeatRuns).values({ companyId, agentId: childAgent!.id, issueId: duplicate!.id,
      status: "running", invocationSource: "assignment", triggerDetail: "system", startedAt: new Date(started),
      contextSnapshot: { issueId: duplicate!.id } }).returning();
    // The sibling's run started 1.6 s later, so it is the agent's newest running run.
    const [siblingRun] = await db.insert(heartbeatRuns).values({ companyId, agentId: childAgent!.id, issueId: sibling!.id,
      status: "running", invocationSource: "assignment", triggerDetail: "system", startedAt: new Date(started + 1_600),
      contextSnapshot: { issueId: sibling!.id } }).returning();
    await db.update(issues).set({ executionRunId: siblingRun!.id, executionLockedAt: new Date(started + 1_600) })
      .where(eq(issues.id, sibling!.id));
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      // A person's Cancel in the board UI and an agent's task tool both send PATCH /issues/:id with status=cancelled.
      req.actor = canceller === "person"
        ? { type: "board", userId: "board-user", companyIds: [companyId], isInstanceAdmin: true, source: "local_implicit" }
        : { type: "agent", agentId: parentAgent!.id, companyId, runId: parentRun!.id, source: "agent_jwt" };
      next();
    });
    app.use("/api", issueRoutes(db, {} as any));
    app.use(errorHandler);
    return { app, duplicate: duplicate!, duplicateRun: duplicateRun!, siblingRun: siblingRun! };
  }

  const run = async (id: string) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id)))[0]!;

  // The binding names the run that checked the task out. When a parent's run checked out its child, cancelling the
  // child must not stop the parent's run, which is working the parent task.
  it.each(["person", "parent_agent"] as const)("a %s's Cancel leaves a run that is working another task running", async canceller => {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Cancel own run", issuePrefix: `D${companyId.slice(0, 6)}` });
    const [parentAgent] = await db.insert(agents).values({ companyId, name: "Parent", role: "engineer", adapterType: "process",
      status: "active" }).returning();
    const [childAgent] = await db.insert(agents).values({ companyId, name: "Child worker", role: "engineer", adapterType: "process",
      status: "active", reportsTo: parentAgent!.id }).returning();
    const [parentIssue] = await db.insert(issues).values({ companyId, title: "Parent task", status: "in_progress",
      assigneeAgentId: parentAgent!.id }).returning();
    const startedAt = new Date(Date.now() - 60_000);
    const [parentRun] = await db.insert(heartbeatRuns).values({ companyId, agentId: parentAgent!.id, issueId: parentIssue!.id,
      status: "running", invocationSource: "assignment", triggerDetail: "system", startedAt,
      contextSnapshot: { issueId: parentIssue!.id } }).returning();
    await db.update(issues).set({ executionRunId: parentRun!.id, executionLockedAt: startedAt }).where(eq(issues.id, parentIssue!.id));
    // The parent's run checked out the child, so the child's binding names the parent's run.
    const [child] = await db.insert(issues).values({ companyId, title: "Duplicate child", status: "in_progress",
      parentId: parentIssue!.id, createdByAgentId: parentAgent!.id, assigneeAgentId: childAgent!.id,
      executionRunId: parentRun!.id, checkoutRunId: parentRun!.id, executionLockedAt: startedAt }).returning();
    // The parent has other open children, so this Cancel does not complete its children.
    await db.insert(issues).values({ companyId, title: "Sibling child", status: "in_progress", parentId: parentIssue!.id,
      createdByAgentId: parentAgent!.id, assigneeAgentId: childAgent!.id });
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = canceller === "person"
        ? { type: "board", userId: "board-user", companyIds: [companyId], isInstanceAdmin: true, source: "local_implicit" }
        : { type: "agent", agentId: parentAgent!.id, companyId, runId: parentRun!.id, source: "agent_jwt" };
      next();
    });
    app.use("/api", issueRoutes(db, {} as any));
    app.use(errorHandler);
    const response = await request(app).patch(`/api/issues/${child!.id}`).send({ status: "cancelled" });
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    expect(await run(parentRun!.id)).toMatchObject({ status: "running", errorCode: null });
  }, 60_000);

  // The same, for a parent's native run and for every board path that stops the task's run: a close (Cancel or
  // done) stops the board's active executor before the task's tool binding is released, and a comment can interrupt.
  it.each([["person", "native", "cancelled"], ["person", "native", "done"], ["person", "legacy", "cancelled"],
    ["parent_agent", "native", "cancelled"], ["person", "native", "comment interrupt"]] as const)(
    "a %s's change to a child that the parent's %s run checked out (%s) leaves the parent's run running", async (canceller, mode, change) => {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Cancel own run", issuePrefix: `E${companyId.slice(0, 6)}` });
    const [parentAgent] = await db.insert(agents).values({ companyId, name: "Parent", role: "engineer", adapterType: "process",
      status: "active" }).returning();
    const [childAgent] = await db.insert(agents).values({ companyId, name: "Child worker", role: "engineer", adapterType: "process",
      status: "active", reportsTo: parentAgent!.id }).returning();
    const [parentIssue] = await db.insert(issues).values({ companyId, title: "Parent task", status: "in_progress",
      assigneeAgentId: parentAgent!.id }).returning();
    const startedAt = new Date(Date.now() - 60_000);
    const [parentRun] = await db.insert(heartbeatRuns).values({ companyId, agentId: parentAgent!.id, issueId: parentIssue!.id,
      ...(mode === "native" ? { runtimeMode: "native", nativeIssueId: parentIssue!.id } : {}),
      status: "running", invocationSource: "assignment", triggerDetail: "system", startedAt,
      contextSnapshot: { issueId: parentIssue!.id } }).returning();
    await db.update(issues).set({ executionRunId: parentRun!.id, executionLockedAt: startedAt }).where(eq(issues.id, parentIssue!.id));
    const [child] = await db.insert(issues).values({ companyId, title: "Child", status: "in_progress",
      parentId: parentIssue!.id, createdByAgentId: parentAgent!.id, assigneeAgentId: childAgent!.id,
      executionRunId: parentRun!.id, checkoutRunId: parentRun!.id, executionLockedAt: startedAt }).returning();
    // The parent has other open children, so this change does not complete its children.
    await db.insert(issues).values({ companyId, title: "Sibling child", status: "in_progress", parentId: parentIssue!.id,
      createdByAgentId: parentAgent!.id, assigneeAgentId: childAgent!.id });
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = canceller === "person"
        ? { type: "board", userId: "board-user", companyIds: [companyId], isInstanceAdmin: true, source: "local_implicit" }
        : { type: "agent", agentId: parentAgent!.id, companyId, runId: parentRun!.id, source: "agent_jwt" };
      next();
    });
    app.use("/api", issueRoutes(db, {} as any));
    app.use(errorHandler);
    const response = await request(app).patch(`/api/issues/${child!.id}`)
      .send(change === "comment interrupt" ? { comment: "Please stop this one", interrupt: true } : { status: change });
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    expect(await run(parentRun!.id)).toMatchObject({ status: "running", errorCode: null });
  }, 60_000);

  // An assignee's heartbeat run that finished one task, released it and checked out another of its tasks keeps its
  // first task's binding (self-checkout makes no new run). It holds the second task's lock and is working it, so a
  // Cancel of that task still stops it.
  it("a person's Cancel stops the assignee's own run that released another task and checked this one out", async () => {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Cancel own run", issuePrefix: `F${companyId.slice(0, 6)}` });
    const [worker] = await db.insert(agents).values({ companyId, name: "Worker", role: "engineer", adapterType: "process",
      status: "active" }).returning();
    const [first] = await db.insert(issues).values({ companyId, title: "First task", status: "done",
      assigneeAgentId: worker!.id }).returning();
    const startedAt = new Date(Date.now() - 60_000);
    const [heartbeatRun] = await db.insert(heartbeatRuns).values({ companyId, agentId: worker!.id, issueId: first!.id,
      status: "running", invocationSource: "timer", triggerDetail: "system", startedAt,
      contextSnapshot: { issueId: first!.id } }).returning();
    const [second] = await db.insert(issues).values({ companyId, title: "Second task", status: "in_progress",
      assigneeAgentId: worker!.id, checkoutRunId: heartbeatRun!.id, executionRunId: heartbeatRun!.id,
      executionLockedAt: new Date() }).returning();
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", userId: "board-user", companyIds: [companyId], isInstanceAdmin: true, source: "local_implicit" };
      next();
    });
    app.use("/api", issueRoutes(db, {} as any));
    app.use(errorHandler);
    const response = await request(app).patch(`/api/issues/${second!.id}`).send({ status: "cancelled" });
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    expect(await run(heartbeatRun!.id)).toMatchObject({ status: "cancelled", errorCode: "issue_cancelled" });
  }, 60_000);

  it.each(["person", "parent_agent"] as const)("a %s's Cancel stops the cancelled task's live run, not the agent's newest run", async canceller => {
    const f = await fixture(canceller);
    const response = await request(f.app).patch(`/api/issues/${f.duplicate.id}`).send({ status: "cancelled" });
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    expect(await run(f.duplicateRun.id)).toMatchObject({ status: "cancelled", errorCode: "issue_cancelled" });
    expect((await run(f.siblingRun.id)).status).toBe("running");
    const [task] = await db.select().from(issues).where(eq(issues.id, f.duplicate.id));
    // Stopping the task's own run also releases the task's execution lock.
    expect(task).toMatchObject({ status: "cancelled", executionRunId: null, executionLockedAt: null });
  }, 60_000);
});
