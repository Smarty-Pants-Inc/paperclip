// test-budget:allow-standalone-db: the trigger must affect only this test's disposable database.
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, heartbeatRuns, issues } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

describe("board review after a failed request write", () => {
  const pg = useEmbeddedPostgres("paperclip-lost-board-review-");

  it("starts one reviewer when the review committed but its first wake insert failed", async () => {
    const { db } = pg;
    const { companyId, actor, userId } = await seedCompanyWithBoardAccess(db, "Review after commit");
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`,
      createdAt: new Date(), updatedAt: new Date() });
    const workerId = randomUUID(), reviewerId = randomUUID(), stageId = randomUUID();
    await db.insert(agents).values([workerId, reviewerId].map(id => ({
      id, companyId, name: id === reviewerId ? "Reviewer" : "Assignee", status: "idle", role: "engineer",
      adapterType: "process", adapterConfig: {},
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    })));
    const [task] = await db.insert(issues).values({ companyId, title: "Work for review", status: "todo",
      assigneeAgentId: workerId, responsibleUserId: userId }).returning();
    const issueId = task!.id;
    // A sequence advance survives rollback. Observe it before invoking either
    // recovery pass, so a late route write cannot make the test pass.
    await db.execute(sql`create sequence test_review_attempt`);
    await db.execute(sql`create function test_fail_review_once() returns trigger as $$
      begin
        if NEW.reason = 'execution_review_requested' and nextval('test_review_attempt') = 1 then
          raise exception 'injected review request failure';
        end if;
        return NEW;
      end;
    $$ language plpgsql`);
    await db.execute(sql`create trigger test_fail_review before insert on agent_wakeup_requests
      for each row execute function test_fail_review_once()`);
    await request(routeApp(db, actor, issueRoutes)).patch(`/api/issues/${issueId}`).send({
      status: "in_review", executionPolicy: {
        stages: [{ id: stageId, type: "review", participants: [{ type: "agent", agentId: reviewerId }] }],
      },
    }).expect(200);
    await vi.waitFor(async () => {
      const [row] = await db.execute<{ is_called: boolean }>(sql`select is_called from test_review_attempt`);
      expect(row?.is_called).toBe(true);
    }, { timeout: 5_000 });
    const [saved] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(saved).toMatchObject({ status: "in_review", executionState: { status: "pending", currentStageId: stageId,
      currentParticipant: { type: "agent", agentId: reviewerId } } });
    const requests = () => db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, reviewerId)));
    const runs = () => db.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, issueId)));
    expect(await requests()).toHaveLength(0);
    expect(await runs()).toHaveLength(0);
    // Finish the review through the agent route. A process that exits without
    // a decision would exercise the separate participant retry instead.
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "agent", agentId: reviewerId, companyId, runId: req.get("X-Paperclip-Run-Id") };
      next();
    });
    app.use("/api", issueRoutes(db, {} as never));
    app.use(errorHandler);
    const server = app.listen(0, "127.0.0.1");
    try {
      await once(server, "listening");
      const addr = server.address();
      if (!addr || typeof addr === "string") throw new Error("Review route did not bind");
      const program = `fetch('http://127.0.0.1:${addr.port}/api/issues/${issueId}', {
        method:'PATCH', headers:{'Content-Type':'application/json', 'X-Paperclip-Run-Id':process.env.PAPERCLIP_RUN_ID},
        body: JSON.stringify({status:'done', comment:'Approved.', expectedExecutionStageId:'${stageId}'})
      }).then(response => { if (!response.ok) throw new Error(String(response.status)); console.log('review-started'); });`;
      await db.update(agents).set({ adapterConfig: { command: process.execPath, args: ["-e", program] } })
        .where(eq(agents.id, reviewerId));
      const heartbeat = heartbeatService(db);
      await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId, skipRelatedRecovery: true });
      await heartbeat.drainActiveRunExecutions();
      await heartbeat.checkAssignedWorkInvariant({ companyId, issueId });
      await heartbeat.drainActiveRunExecutions();
    } finally {
      server.closeAllConnections();
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
    const started = await runs();
    expect(started.map(run => run.agentId)).toEqual([reviewerId]);
    expect(started[0]!.stdoutExcerpt).toContain("review-started");
    expect((await db.select().from(issues).where(eq(issues.id, issueId)))[0]?.status).toBe("done");
    expect(await requests()).toMatchObject([{ reason: "execution_review_requested", runId: started[0]!.id }]);
  }, 60_000);
});
