import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { agents, applyPendingMigrations, companies, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { activityRoutes } from "../routes/activity.js";
import { resolveExternalTestDatabaseUrl } from "./helpers/external-test-database.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const external = resolveExternalTestDatabaseUrl("PAPERCLIP_ISSUE_RUNS_COST_TEST_DATABASE_URL");
const support = external ? { supported: true } : await getEmbeddedPostgresTestSupport();

// A chat page reads the runs that its person messages started, so a reload keeps
// a turn whose run wrote no comment (a stopped turn, or one that only asked a question).
describe.skipIf(!support.supported)("issue runs by request comment", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    if (external) await applyPendingMigrations(external);
    else temporary = await startEmbeddedPostgresTestDatabase("issue-runs-request-");
    db = createDb(external ?? temporary!.connectionString, { maxConnections: 6, idleTimeoutSeconds: 0, maxLifetimeSeconds: 0 });
    db.$client.options.onnotice = () => {};
  }, 30_000);
  afterEach(async () => { await db.execute(sql`truncate companies cascade`); });
  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await temporary?.cleanup(); });

  it("reads only the task's runs that the given comments started", async () => {
    const [company] = await db.insert(companies).values({ name: "Chat", issuePrefix: "CHAT" }).returning();
    const [agent] = await db.insert(agents).values({ name: "Worker", companyId: company!.id }).returning();
    const [chat, other] = await db.insert(issues).values([
      { companyId: company!.id, title: "Chat" }, { companyId: company!.id, title: "Other" },
    ]).returning();
    const [woken, commented, batched, later] = [randomUUID(), randomUUID(), randomUUID(), randomUUID()];
    const run = (issueId: string, contextSnapshot: Record<string, unknown>, second: number) => ({
      companyId: company!.id, agentId: agent!.id, issueId, status: "succeeded", contextSnapshot,
      createdAt: new Date(Date.UTC(2020, 0, 1, 0, 0, second)),
    });
    const [byWake, byComment, byBatch] = await db.insert(heartbeatRuns).values([
      run(chat!.id, { wakeCommentId: woken }, 1),
      run(chat!.id, { commentId: commented }, 2),
      run(chat!.id, { wakeCommentIds: [batched] }, 3),
      run(chat!.id, { wakeCommentId: later }, 4),
      run(chat!.id, {}, 5),
      run(other!.id, { wakeCommentId: woken }, 6),
    ]).returning();
    const app = express();
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "local_implicit", companyIds: [company!.id], userId: "viewer" };
      next();
    });
    app.use("/api", activityRoutes(db));
    app.use(errorHandler);
    const url = `/api/issues/${chat!.id}/runs`;
    const response = await request(app).get(url).query({ requestCommentIds: [woken, commented, batched].join(",") }).expect(200);
    expect(response.body.map((row: { runId: string }) => row.runId)).toEqual([byBatch!.id, byComment!.id, byWake!.id]);
    await request(app).get(url).query({ requestCommentIds: "not-a-uuid" }).expect(400);
  }, 30_000);
});
