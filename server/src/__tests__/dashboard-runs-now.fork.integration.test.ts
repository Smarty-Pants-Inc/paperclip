// Fork: the dashboard summary counts the runs going now and the runs waiting, inside one company.
// test-budget:allow-standalone-db: the summary is read back through its HTTP route from rows of two companies
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { dashboardRoutes } from "../routes/dashboard.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = support.supported ? describe : describe.skip;

describeEmbeddedPostgres("dashboard runs going now", () => {
  let db!: ReturnType<typeof createDb>;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  const limitName = "PAPERCLIP_SERVER_MAX_RUNNING_RUNS";
  const limitBefore = process.env[limitName];

  beforeAll(async () => {
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-dashboard-runs-now-");
    db = createDb(tempDb.connectionString);
  }, 120_000);

  afterAll(async () => {
    if (limitBefore === undefined) delete process.env[limitName];
    else process.env[limitName] = limitBefore;
    await tempDb?.cleanup();
  });

  async function seedCompany(agentCount: number) {
    const companyId = randomUUID();
    await db.insert(companies).values({
      id: companyId,
      name: "Runs",
      issuePrefix: `R${companyId.replaceAll("-", "").slice(0, 6).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false,
    });
    const agentIds = Array.from({ length: agentCount }, () => randomUUID());
    await db.insert(agents).values(agentIds.map((id, index) => ({
      // "idle" on purpose: the count comes from runs, never from an agent's status.
      id, companyId, name: `Agent ${index}`, role: "engineer", status: "idle", adapterType: "process",
      adapterConfig: {}, runtimeConfig: {}, permissions: {},
    })));
    return { companyId, agentIds };
  }

  async function seedRun(companyId: string, agentId: string, status: string) {
    const issueId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Task", status: "in_progress", priority: "medium" });
    await db.insert(heartbeatRuns).values({
      companyId, agentId, status, scopeKind: "issue", issueId, contextSnapshot: { issueId },
    });
  }

  it("counts this company's running and queued runs, and reports the server's limit when one is set", async () => {
    const own = await seedCompany(2);
    const other = await seedCompany(1);
    for (let index = 0; index < 5; index += 1) await seedRun(own.companyId, own.agentIds[index % 2]!, "running");
    await seedRun(own.companyId, own.agentIds[0]!, "queued");
    await seedRun(own.companyId, own.agentIds[0]!, "scheduled_retry");
    await seedRun(own.companyId, own.agentIds[1]!, "succeeded");
    await seedRun(other.companyId, other.agentIds[0]!, "running");
    await seedRun(other.companyId, other.agentIds[0]!, "queued");

    const app = express();
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "local_implicit", userId: "board" };
      next();
    });
    app.use("/api", dashboardRoutes(db));
    app.use(errorHandler);

    delete process.env[limitName];
    const unlimited = await request(app).get(`/api/companies/${own.companyId}/dashboard`);
    expect(unlimited.status).toBe(200);
    expect(unlimited.body.runs).toEqual({ running: 5, agentsRunning: 2, waiting: 1, limit: null });
    expect(unlimited.body.agents).toEqual({ active: 2, running: 0, paused: 0, error: 0 });

    process.env[limitName] = "110";
    const limited = await request(app).get(`/api/companies/${own.companyId}/dashboard`);
    expect(limited.body.runs).toEqual({ running: 5, agentsRunning: 2, waiting: 1, limit: 110 });
  });
});
