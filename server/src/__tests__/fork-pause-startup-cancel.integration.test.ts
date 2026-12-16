import { randomUUID as id } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { agents, agentWakeupRequests as wakes, authUsers, companies, companyMemberships, createDb, heartbeatRuns as runs, issueComments,
  issues, issueTreeHoldMembers, issueTreeHolds, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, type EmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueTreeControlRoutes } from "../routes/issue-tree-control.js";
import { errorHandler } from "../middleware/index.js";

let database: EmbeddedPostgresTestDatabase; let db: Db;
beforeAll(async () => { database = await startEmbeddedPostgresTestDatabase("startup-cancel-"); db = createDb(database.connectionString); }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
afterAll(async () => { await heartbeatService(db).drainActiveRunExecutions().catch(() => undefined); await db?.$client.end({ timeout: 5 }); await database?.cleanup(); });

// A pause that cancels a person's message run while its native session is still starting (prepared, no process
// requested, the coordinator never claimed) leaves the task blocked: the release finds no work to resume and starts
// no run, so the message is never answered. The case states the wanted outcome and is marked as failing until the
// resume reaches that run; remove the marker with the fix.
describe("a pause that cancels a message run during native startup", () => {
  it.fails("is resumed on release: the message gets a run and the task is not left blocked", async () => {
    const companyId = id(), issueId = id(), agentId = id(), userId = id();
    const earlier = new Date(Date.now() - 30_000);
    await db.insert(authUsers).values({ id: userId, name: "Operator", email: `${userId}@example.test`, createdAt: earlier, updatedAt: earlier });
    await db.insert(companies).values({ id: companyId, name: "Startup cancel", issuePrefix: `S${companyId.slice(0, 7)}`, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: agentId, role: "engineer", status: "idle", adapterType: "process",
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Task", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId });
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId, body: "Please continue" }).returning();
    const [wake] = await db.insert(wakes).values({ companyId, agentId, source: "issue", reason: "issue_commented", status: "queued",
      requestedByActorType: "user", requestedByActorId: userId, payload: { issueId, commentId: comment.id } }).returning();
    const [startingRun] = await db.insert(runs).values({ companyId, agentId, issueId, status: "running", runtimeMode: "native", nativeIssueId: issueId,
      executionStage: "preparing", startedAt: new Date(), wakeupRequestId: wake.id, responsibleUserId: userId,
      contextSnapshot: { issueId, wakeCommentId: comment.id } }).returning();
    await db.update(wakes).set({ runId: startingRun.id, status: "claimed" }).where(eq(wakes.id, wake.id));
    await db.update(issues).set({ executionRunId: startingRun.id, executionLockedAt: new Date() }).where(and(eq(issues.id, issueId), eq(issues.companyId, companyId)));
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: startingRun.id, phase: "starting", attempt: 0, controllerGeneration: 0 });
    const pausedAt = new Date();
    const [hold] = await db.insert(issueTreeHolds).values({ companyId, rootIssueId: issueId, mode: "pause", status: "active",
      createdByActorType: "user", createdByUserId: userId, createdAt: pausedAt, updatedAt: pausedAt }).returning();
    await db.insert(issueTreeHoldMembers).values({ holdId: hold.id, companyId, issueId, issueTitle: "Task", issueStatus: "in_progress",
      activeRunId: startingRun.id, skipped: false });
    await heartbeatService(db).cancelRun(startingRun.id, "Cancelled by a user's subtree pause", {
      resultJson: { cancelledByActorType: "user", cancelledByUserId: userId } });
    await db.update(issues).set({ executionRunId: null }).where(and(eq(issues.id, issueId), eq(issues.companyId, companyId)));
    // Keep the agent's one concurrency slot busy on another task, so a resumed run is admitted without starting a process.
    await db.insert(runs).values({ companyId, agentId, invocationSource: "automation", triggerDetail: "system",
      status: "running", startedAt: new Date(), contextSnapshot: { wakeReason: "test_busy_slot" } });
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      (req as unknown as { actor: unknown }).actor = { type: "board", userId, companyIds: [companyId], source: "session",
        memberships: [{ companyId, membershipRole: "owner", status: "active" }], isInstanceAdmin: false };
      next();
    });
    app.use("/api", issueTreeControlRoutes(db));
    app.use(errorHandler);
    const released = await request(app).post(`/api/issues/${issueId}/tree-holds/${hold.id}/release`).send({ metadata: { wakeAgents: true } });
    expect(released.status).toBe(200);
    const [task] = await db.select({ status: issues.status }).from(issues).where(eq(issues.id, issueId));
    const followUp = (await db.select({ id: runs.id, status: runs.status }).from(runs).where(and(eq(runs.companyId, companyId), eq(runs.issueId, issueId))))
      .filter(run => run.id !== startingRun.id && run.status !== "cancelled");
    expect(task?.status).not.toBe("blocked");
    expect(followUp).toHaveLength(1);
  });
});
