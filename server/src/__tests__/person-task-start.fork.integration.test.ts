import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns, issues, startEmbeddedPostgresTestDatabase, type Db } from "@paperclipai/db";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { issueRoutes } from "../routes/issues.js";
import { boardAuthService } from "../services/board-auth.js";
import { heartbeatService } from "../services/heartbeat.js";

// Each case writes only its own company, board accounts and work. Real signed board requests,
// admission, postgres and process adapter. The fixture owns the database through the final drain.
describe("a person writes on a task", () => {
  let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
  beforeAll(async () => {
    pg = await startEmbeddedPostgresTestDatabase("person-start-");
    db = createDb(pg.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterEach(async () => {
    await heartbeatService(db).drainActiveRunExecutions();
    vi.unstubAllEnvs();
  });
  afterAll(async () => { await db?.$client.end(); await pg?.cleanup(); });

  async function setup(count = 1, heartbeat = {}, adapterConfig: Record<string, unknown> = { command: "true" }) {
    const users = Array.from({ length: count }, () => randomUUID()), owner = users[0]!;
    await db.insert(authUsers).values(users.map(id => ({ id, name: id, email: id + "@example.test",
      createdAt: new Date(), updatedAt: new Date() })));
    const companyId = randomUUID(), agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Writing", issuePrefix: "W" + owner.slice(0, 6), defaultResponsibleUserId: owner });
    await db.insert(companyMemberships).values(users.map(principalId => ({ companyId, principalId, principalType: "user" as const,
      membershipRole: "operator" as const, status: "active" as const })));
    await db.insert(agents).values({ companyId, id: agentId, name: "Writer", status: "idle", role: "engineer",
      adapterType: "process", adapterConfig, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1, ...heartbeat } } });
    const app = express();
    app.use(express.json(), actorMiddleware(db, { deploymentMode: "authenticated" }));
    app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
    app.use(errorHandler);
    const keys = await Promise.all(users.map(userId => boardAuthService(db).createNamedBoardApiKey({ companyId, userId, name: "Writer" })));
    const post = (path: string, n = 0) => request(app).post("/api/issues/" + path).set("Authorization", "Bearer " + keys[n]!.token);
    const comment = (id: string, n = 0) => post(id + "/comments", n).send({ body: "Check this " + n }).expect(201);
    const issue = async (status = "todo") => (await db.insert(issues).values({ companyId, title: "Check", status,
      assigneeAgentId: agentId, responsibleUserId: owner }).returning())[0]!;
    const runs = (id: string) => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, id));
    const work = { companyId, agentId, responsibleUserId: owner, invocationSource: "automation" as const };
    const fill = async () => {
      const busy = await issue("in_progress");
      await db.insert(heartbeatRuns).values({ ...work, status: "running", issueId: busy.id,
        startedAt: new Date(), contextSnapshot: { issueId: busy.id } });
      vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "1");
    };
    return { issue, post, comment, runs, work, fill };
  }

  it("keeps a service account in line even when it posts through the board", async () => {
    const t = await setup();
    await t.fill();
    const { id } = await t.issue();
    await db.update(companies).set({ serviceAccountUserIds: [t.work.responsibleUserId] }).where(eq(companies.id, t.work.companyId));
    await t.comment(id);
    await expect.poll(async () => (await t.runs(id)).length).toBe(1);
    await heartbeatService(db).resumeQueuedRunsAfterDrain();
    expect((await t.runs(id)).map(r => r.status)).toEqual(["queued"]);
  });

  it("keeps the agent's daily cost stop", async () => {
    const t = await setup(1, { maxDailyCostCents: 0 });
    const { id } = await t.issue();
    await t.comment(id);
    await heartbeatService(db).drainActiveRunExecutions();
    expect(await t.runs(id)).toHaveLength(0);
  });
});
