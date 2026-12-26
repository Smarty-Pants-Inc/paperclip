// Fork suite. A task that waits for another task stays as it is when an agent it isn't assigned to asks to cancel it.
// A person cancels it as before. The real route and a real PostgreSQL.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agentWakeupRequests, agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueRelations, issues } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a colleague's task that another task still blocks", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-blocked-task-colleague-");
    db = createDb(temporary.connectionString);
  }, 60_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  /** The gardener's task waits for another one that is still open. A colleague is at work in the same company. */
  async function seed() {
    const companyId = randomUUID(), userId = randomUUID(), gardenerId = randomUUID(), colleagueId = randomUUID();
    const taskId = randomUUID(), awaitedId = randomUUID(), runId = randomUUID();
    const prefix = `B${companyId.replaceAll("-", "").slice(0, 7).toUpperCase()}`;
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.invalid`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Garden", issuePrefix: prefix, requireBoardApprovalForNewAgents: false,
      defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values([[gardenerId, "Gardener"], [colleagueId, "Colleague"]].map(([id, name]) => ({ id: id!, companyId, name: name!,
      role: "engineer", status: "idle", adapterType: "codex_local", adapterConfig: {}, runtimeConfig: {}, permissions: {} })));
    await db.insert(issues).values([
      { id: awaitedId, companyId, title: "Buy the seeds", status: "todo", priority: "medium", issueNumber: 1, identifier: `${prefix}-1` },
      { id: taskId, companyId, title: "Sow the north bed", status: "blocked", priority: "medium", assigneeAgentId: gardenerId,
        issueNumber: 2, identifier: `${prefix}-2` },
    ]);
    await db.insert(issueRelations).values({ companyId, issueId: awaitedId, relatedIssueId: taskId, type: "blocks" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: colleagueId, invocationSource: "manual", status: "running",
      startedAt: new Date(), contextSnapshot: { issueId: taskId } });
    const cancel = (actor: Express.Request["actor"]) => {
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => { req.actor = actor; next(); });
      app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
      app.use(errorHandler);
      return request(app).patch(`/api/issues/${taskId}`).send({ status: "cancelled" });
    };
    const task = async () => (await db.select().from(issues).where(eq(issues.id, taskId)))[0]!;
    return { companyId, userId, gardenerId, cancel, task,
      colleague: { type: "agent", source: "agent_jwt", companyId, agentId: colleagueId, runId } as Express.Request["actor"],
      person: { type: "board", source: "session", userId, companyIds: [companyId] } as Express.Request["actor"] };
  }

  it("stays as it is when a colleague's agent asks to cancel it", async () => {
    const f = await seed();
    const before = await f.task();
    const answer = await f.cancel(f.colleague);
    process.stdout.write(`REFUSAL ${answer.status} ${JSON.stringify(answer.body).slice(0, 700)}\n`);
    expect([403, 409], JSON.stringify(answer.body)).toContain(answer.status);
    expect(await f.task()).toEqual(before);
    expect(before).toMatchObject({ status: "blocked", assigneeAgentId: f.gardenerId, cancelledAt: null });
    expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId))).toEqual([]);
  });

  it("is cancelled when a person asks for it", async () => {
    const f = await seed();
    const answer = await f.cancel(f.person);
    expect(answer.status, JSON.stringify(answer.body)).toBe(200);
    expect(await f.task()).toMatchObject({ status: "cancelled", assigneeAgentId: f.gardenerId });
  });
});
