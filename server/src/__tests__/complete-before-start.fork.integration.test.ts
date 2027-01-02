import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns,
  issueComments, issueRelations, issues, type Db } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

describe("completing another task before its queued run starts", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
  const postingPools: Db[] = [];
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("complete-before-start-");
    db = createDb(temporary.connectionString);
  }, 120_000);
  afterAll(async () => {
    // A claim declined at a held permission row schedules another dispatch pass.
    // Stop accepting those passes before tearing down the test database.
    closeProcessRunAdmission();
    try {
      if (db) await heartbeatService(db).drainActiveRunExecutions();
      await Promise.all(postingPools.map(pool => pool.$client.end()));
      await db?.$client.end();
      await temporary?.cleanup();
    } finally {
      resetProcessRunAdmissionForTests();
    }
  });

  async function setup(status = "todo", checkout = false) {
    const companyId = randomUUID(), agentId = randomUUID(), peer = randomUUID(), person = randomUUID();
    const issueId = randomUUID(), other = randomUUID(), runId = randomUUID(), wakeId = randomUUID();
    await db.insert(authUsers).values({ id: person, name: "Member", email: person + "@example.test",
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Workshop", issuePrefix: "W" + companyId.slice(0, 7).toUpperCase(),
      defaultResponsibleUserId: person, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person, membershipRole: "admin", status: "active" });
    await db.insert(agents).values([agentId, peer].map(id => ({ id, companyId, name: id, role: "engineer", status: "idle",
      adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", ""], cwd: process.cwd() },
      runtimeConfig: { heartbeat: { wakeOnDemand: true, intervalSec: 0, maxConcurrentRuns: 4 } } })));
    await db.insert(issues).values([
      { id: issueId, companyId, title: "Ready", status, assigneeAgentId: agentId, responsibleUserId: person },
      { id: other, companyId, title: "Current", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: person },
    ]);
    await db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId, source: "assignment",
      reason: "issue_assigned", status: "queued", payload: { issueId } });
    const [current] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: other, nativeIssueId: other,
      runtimeMode: "native", status: "running", startedAt: new Date(), invocationSource: "assignment", responsibleUserId: person,
      contextSnapshot: { issueId: other, taskId: other } }).returning();
    await db.update(issues).set({ checkoutRunId: current!.id, executionRunId: current!.id }).where(eq(issues.id, other));
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, status: "queued", wakeupRequestId: wakeId,
      invocationSource: "assignment", responsibleUserId: person, contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_assigned" } });
    await db.update(agentWakeupRequests).set({ runId }).where(eq(agentWakeupRequests.id, wakeId));
    await db.update(issues).set({ executionLockedAt: new Date(), executionRunId: checkout ? null : runId,
      checkoutRunId: checkout ? runId : null }).where(eq(issues.id, issueId));
    const server = (through: Db, actor: Express.Request["actor"]) => {
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => { req.actor = actor; next(); });
      app.use("/api", issueRoutes(through, {} as never));
      app.use(errorHandler);
      return app;
    };
    const app = server(db, { type: "agent", source: "agent_jwt", agentId, companyId, runId: current!.id } as Express.Request["actor"]);
    const close = async () => request(app).patch("/api/issues/" + issueId).send({ status: "done" });
    const read = async () => ({
      issue: (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!,
      run: (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!,
      wake: (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeId)))[0]!,
    });
    const changeRun = (patch: Partial<typeof heartbeatRuns.$inferInsert>) => db.update(heartbeatRuns).set(patch).where(eq(heartbeatRuns.id, runId));
    return { companyId, agentId, peer, person, issueId, runId, wakeId, close, read, changeRun, server };
  }

  const closed = {
    issue: { status: "done", executionRunId: null, checkoutRunId: null, executionLockedAt: null },
    run: { status: "cancelled", startedAt: null, finishedAt: expect.any(Date) },
    wake: { status: expect.stringMatching(/^(cancelled|skipped)$/), finishedAt: expect.any(Date) },
  };
  it.each([["todo", false], ["in_progress", false], ["in_progress", true]] as const)(
    "ends the waiting start atomically (status %s, checkout only: %s)", async (status, checkout) => {
      const t = await setup(status, checkout);
      const response = await t.close();
      expect(response.status, JSON.stringify(response.body.details)).toBe(200);
      expect(await t.read()).toMatchObject(closed);
      await heartbeatService(db).resumeQueuedRunsForAgent(t.companyId, t.agentId);
      expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, t.issueId))).toMatchObject([closed.run]);
    });

  it.each(["person", "agent"] as const)("does not discard an unread %s comment", async author => {
    const t = await setup();
    const [comment] = await db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, body: "One more correction",
      ...(author === "person" ? { authorType: "user", authorUserId: t.person } : { authorType: "agent", authorAgentId: t.peer }) }).returning();
    const context = { issueId: t.issueId, wakeCommentIds: [comment!.id], wakeReason: "issue_commented" };
    await t.changeRun({ contextSnapshot: context });
    await db.update(agentWakeupRequests).set({ payload: { issueId: t.issueId, _paperclipWakeContext: context } }).where(eq(agentWakeupRequests.id, t.wakeId));
    const before = await t.read();
    const response = await t.close();
    expect([response.status, response.body.details?.code]).toEqual([409, author + "_message_waits"]);
    expect(await t.read()).toEqual(before);
    // Once the comment is withdrawn, the same wait is safe to end.
    await db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, comment!.id));
    expect((await t.close()).status).toBe(200);
  });

  it("ignores old notes and the assignee's own comment while waiting", async () => {
    const t = await setup();
    const common = { companyId: t.companyId, issueId: t.issueId, authorType: "agent" as const };
    await db.insert(issueComments).values([
      { ...common, authorAgentId: t.peer, body: "Previous work", createdAt: new Date(0) },
      { ...common, authorAgentId: t.agentId, body: "Ready to close" },
    ]);
    expect((await t.close()).status).toBe(200);
    expect(await t.read()).toMatchObject(closed);
  });

  async function commentRace(sender: string) {
    const t = await setup();
    const [peerRun] = await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.peer,
      invocationSource: "automation", status: "running", startedAt: new Date(), responsibleUserId: t.person }).returning();
    const actor = sender === "person"
      ? { type: "board", source: "session", userId: t.person, companyIds: [t.companyId], isInstanceAdmin: false,
          memberships: [{ companyId: t.companyId, membershipRole: "admin", status: "active" }] }
      : { type: "agent", source: "agent_jwt", agentId: t.peer, companyId: t.companyId, runId: peerRun!.id };
    const body = "Please include the missing month before closing.";
    const carriers = async () => {
      const wakes = await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests)
        .where(eq(agentWakeupRequests.companyId, t.companyId));
      const runs = await db.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
        .where(eq(heartbeatRuns.issueId, t.issueId));
      return JSON.stringify([wakes, runs]);
    };
    const posting = createDb(temporary.connectionString);
    postingPools.push(posting);
    const post = () => request(t.server(posting, actor as Express.Request["actor"]))
      .post("/api/issues/" + t.issueId + "/comments").send({ body, ...(sender === "agent with resume" ? { resume: true } : {}) });
    const patch = (fields: Record<string, unknown>, minimal: boolean) => request(t.server(posting, actor as Express.Request["actor"]))
      .patch("/api/issues/" + t.issueId).set("Prefer", minimal ? "return=minimal" : "return=representation")
      .send({ comment: body, ...(sender === "agent with resume" ? { resume: true } : {}), ...fields });
    return { t, posting, body, post, patch, carriers };
  }

  it.each(["agent", "agent with resume", "person"])("keeps a committed %s POST before its wake is recorded", async sender => {
    const { t, posting, body, post, carriers } = await commentRace(sender);
    // Pause only the POST, after the actual commit is visible on another connection.
    let saved: string | undefined;
    let result: unknown;
    const commit = posting.transaction.bind(posting);
    posting.transaction = async (callback, config) => {
      const value = await commit(callback, config);
      if (!saved) {
        const [comment] = await db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId));
        if (comment?.body === body) {
          saved = comment.id;
          const named = (await carriers()).includes(saved);
          const response = await t.close();
          const { issue, run, wake } = await t.read();
          result = { named, status: response.status, code: response.body.details?.code, task: issue.status,
            lock: issue.executionRunId, run: run.status, wake: wake.status };
        }
      }
      return value;
    };
    closeProcessRunAdmission();
    try {
      const response = await post();
      expect(response.status, JSON.stringify(response.body.details)).toBe(201);
      expect(saved).toBe(response.body.id);
      expect(result).toEqual({ named: false, status: 409, code: sender === "person" ? "person_message_waits" : "agent_message_waits",
        task: "todo", lock: t.runId, run: "queued", wake: "queued" });
      await expect.poll(carriers, { timeout: 10_000 }).toContain(saved!);
    } finally {
      resetProcessRunAdmissionForTests();
    }
  }, 30_000);

  it.each(["agent", "agent with resume", "person"])("closes after the %s POST reads open but before it saves", async sender => {
    const { t, posting, post, carriers } = await commentRace(sender);
    const commit = posting.transaction.bind(posting);
    let closeStatus: number | undefined;
    // The POST has read the issue. Let the other pool finish the close before the POST takes its lock.
    posting.transaction = async (callback, config) => {
      if (closeStatus === undefined) closeStatus = (await t.close()).status;
      return commit(callback, config);
    };
    const comments = () => db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId));
    closeProcessRunAdmission();
    try {
      let response = await post();
      expect(closeStatus).toBe(200);
      expect((await t.read()).run).toMatchObject(closed.run);
      if (sender === "agent") {
        expect(response.status).toBe(201);
        expect(response.body.delivery).toMatchObject({ woken: false, reason: "issue_done" });
        expect(await comments()).toMatchObject([{ id: response.body.id }]);
        expect(await t.read()).toMatchObject(closed);
        expect(await carriers()).not.toContain(response.body.id);
        return;
      }
      if (sender === "agent with resume") {
        expect([response.status, response.body.details?.code]).toEqual([409, "issue_closed_before_comment"]);
        expect(await comments()).toHaveLength(0);
        expect(await t.read()).toMatchObject(closed);
        // Only a fresh request can authorize reopening against the new state.
        response = await post();
      }
      expect(response.status, JSON.stringify(response.body.details)).toBe(201);
      await expect.poll(carriers, { timeout: 10_000 }).toContain(response.body.id);
      expect((await t.read()).issue.status).toBe("todo");
      expect(await comments()).toMatchObject([{ id: response.body.id }]);
    } finally {
      resetProcessRunAdmissionForTests();
    }
  }, 30_000);

  it.each([
    { sender: "agent", path: "plain" },
    { sender: "agent", path: "minimal" },
    { sender: "agent with resume", path: "plain" },
    { sender: "person", path: "plain" },
    { sender: "person", path: "structured" },
    { sender: "person", path: "after update" },
  ])("closes while a $sender PATCH is pending ($path)", async ({ sender, path }) => {
    const { t, posting, patch, carriers } = await commentRace(sender);
    const comments = () => db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId));
    const commit = posting.transaction.bind(posting);
    let closeStatus: number | undefined;
    posting.transaction = async (callback, config) => {
      if (closeStatus === undefined && path !== "after update") closeStatus = (await t.close()).status;
      const value = await commit(callback, config);
      // A plain board edit and its comment can commit separately. Close between the two.
      if (closeStatus === undefined && (await t.read()).issue.priority === "high" && !(await comments()).length) {
        closeStatus = (await t.close()).status;
      }
      return value;
    };
    const fields = path === "structured" ? { commentKvLabels: { topic: "dates" } }
      : path === "after update" ? { priority: "high" } : {};
    closeProcessRunAdmission();
    try {
      let response = await patch(fields, path === "minimal");
      expect(closeStatus, JSON.stringify(response.body.details)).toBe(200);
      expect((await t.read()).run).toMatchObject(closed.run);
      if (sender === "agent with resume") {
        expect([response.status, response.body.details?.code]).toEqual([409, "issue_closed_before_comment"]);
        expect(await comments()).toHaveLength(0);
        expect(await t.read()).toMatchObject(closed);
        response = await patch(fields, false);
      }
      expect(response.status, JSON.stringify(response.body.details)).toBe(200);
      const id = response.body.comment.id;
      expect(await comments()).toMatchObject([{ id }]);
      if (sender === "agent") {
        expect(response.body.delivery).toMatchObject({ woken: false, reason: "issue_done" });
        expect(await t.read()).toMatchObject(closed);
        expect(await carriers()).not.toContain(id);
      } else {
        expect(response.body.status).toBe("todo");
        expect((await t.read()).issue.status).toBe("todo");
        await expect.poll(carriers, { timeout: 10_000 }).toContain(id);
      }
    } finally {
      resetProcessRunAdmissionForTests();
    }
  }, 30_000);

  it("keeps another agent's lock, a running turn, and a requeued turn that has already begun", async () => {
    const t = await setup();
    const assign = (id: string) => db.update(issues).set({ assigneeAgentId: id }).where(eq(issues.id, t.issueId));
    await assign(t.peer);
    await t.changeRun({ agentId: t.peer });
    for (const patch of [{}, { agentId: t.agentId, status: "running", startedAt: new Date() }, { status: "queued" }]) {
      if (patch.agentId) await assign(t.agentId);
      await t.changeRun({ ...patch, updatedAt: new Date() });
      const before = await t.read();
      expect(await t.close()).toMatchObject({ status: 409, body: { details: { code: "issue_status_change_live_run" } } });
      expect(await t.read()).toEqual(before);
    }
    await t.changeRun({ startedAt: null });
    expect((await t.close()).status).toBe(200);
  });

  it("starts the dependent when the last blocker closes", async () => {
    const t = await setup();
    const [dependent] = await db.insert(issues).values({ companyId: t.companyId, title: "Continue", status: "blocked",
      assigneeAgentId: t.peer, responsibleUserId: t.person }).returning();
    await db.insert(issueRelations).values({ companyId: t.companyId, issueId: t.issueId, relatedIssueId: dependent!.id, type: "blocks" });
    expect((await t.close()).status).toBe(200);
    await expect.poll(async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, dependent!.id)))
      .some(run => run.startedAt && run.contextSnapshot?.wakeReason === "issue_blockers_resolved"), { timeout: 20_000 }).toBe(true);
    expect(await t.read()).toMatchObject(closed);
  }, 30_000);

  it("races fifty real queue claims against completion without a split result", async () => {
    let completed = 0, started = 0;
    for (let i = 0; i < 50; i++) {
      const t = await setup();
      let release!: () => void;
      const gate = new Promise<void>(resolve => { release = resolve; });
      const queue = heartbeatService(db, { beforeRunAttempt: async () => gate });
      const start = () => queue.resumeQueuedRunsForAgent(t.companyId, t.agentId);
      try {
        // Alternate a simultaneous start with giving the PATCH first place at the task lock.
        let response: Awaited<ReturnType<typeof t.close>>;
        if (i % 2) {
          let close!: ReturnType<typeof t.close>, claim!: ReturnType<typeof start>;
          await db.transaction(async tx => {
            await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, t.issueId)).for("no key update");
            let answered = false;
            close = t.close().finally(() => { answered = true; });
            await expect.poll(async () => answered ? 1 : (await tx.execute(sql`select 1 from pg_stat_activity
              where pg_backend_pid() = any(pg_blocking_pids(pid))`)).length, { interval: 10, timeout: 5_000 }).toBeGreaterThan(0);
            claim = start();
          });
          [response] = await Promise.all([close, claim]);
        } else {
          [response] = await Promise.all([t.close(), start()]);
        }
        const state = await t.read();
        if (response.status === 200) {
          expect(state).toMatchObject(closed);
          completed++;
        } else {
          expect(response.status).toBe(409);
          expect(state).toMatchObject({ issue: { status: "todo", executionRunId: t.runId },
            run: { status: "running", startedAt: expect.any(Date) }, wake: { status: "claimed" } });
          started++;
        }
      } finally {
        if ((await t.read()).run.status === "running") await queue.cancelRun(t.runId, "Test finished");
        release();
        await queue.drainActiveRunExecutions();
      }
    }
    console.info({ completed, started });
    expect(completed).toBeGreaterThan(0);
    expect(started).toBeGreaterThan(0);
  }, 120_000);
});
