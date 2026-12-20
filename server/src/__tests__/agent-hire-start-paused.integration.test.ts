import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRuns } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { approvalRoutes } from "../routes/approvals.js";
import { configureAgentLifecycle } from "../services/agent-lifecycle.js";
import { uniqueIssuePrefix } from "./helpers/issue-prefix.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

if (!embeddedPostgresSupport.supported) {
  console.warn(
    `Skipping agent hire start-paused route tests on this host: ${
      embeddedPostgresSupport.reason ?? "unsupported environment"
    }`,
  );
}

type Db = ReturnType<typeof createDb>;

function boardActor(): Express.Request["actor"] {
  return { type: "board", userId: "local-board", source: "local_implicit" };
}

function createApp(db: Db, actor: Express.Request["actor"]) {
  const app = express();
  app.use(express.json());
  app.use((req, _res, next) => {
    req.actor = actor;
    next();
  });
  app.use("/api", agentRoutes(db));
  app.use("/api", approvalRoutes(db));
  app.use(errorHandler);
  return app;
}

describeEmbeddedPostgres("hiring an agent that starts paused", () => {
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let db: Db;
  const workers: ReturnType<typeof configureAgentLifecycle>[] = [];

  beforeAll(async () => {
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-agent-hire-start-paused-");
    db = createDb(tempDb.connectionString);
  }, 60_000);

  afterEach(async () => {
    for (const worker of workers.splice(0)) await worker.stop();
  });

  afterAll(async () => {
    await tempDb?.cleanup();
  });

  async function seedCompany(requireApproval = false) {
    const id = randomUUID();
    await db.insert(companies).values({
      id,
      name: `Start paused ${id.slice(0, 8)}`,
      issuePrefix: uniqueIssuePrefix("SP"),
      requireBoardApprovalForNewAgents: requireApproval,
      defaultResponsibleUserId: "board-user",
    });
    return id;
  }

  function startLifecycleWorker() {
    const worker = configureAgentLifecycle(db, {
      requiredPluginIds: async () => [],
      runPlugin: async () => "complete",
      runHost: async () => "complete",
    });
    workers.push(worker);
    return worker;
  }

  async function storedAgent(agentId: string) {
    const [row] = await db.select().from(agents).where(eq(agents.id, agentId));
    return row!;
  }

  const runsForAgent = (agentId: string) =>
    db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId));

  it("stores a hire that asks to start paused as paused and refuses wakes until it is resumed", async () => {
    const companyId = await seedCompany(false);
    const app = createApp(db, boardActor());
    const response = await request(app).post(`/api/companies/${companyId}/agent-hires`).send({
      name: "Paused teammate",
      role: "engineer",
      adapterType: "process",
      adapterConfig: {},
      startPaused: true,
    });
    expect(response.status, JSON.stringify(response.body)).toBe(201);
    const agentId = response.body.agent?.id as string;
    expect(agentId).toBeTruthy();
    expect(response.body.agent?.status).toBe("paused");

    const worker = startLifecycleWorker();
    await worker.process(agentId);
    const stored = await storedAgent(agentId);
    expect(stored.status).toBe("paused");
    expect(stored.lifecycleState).toBe("paused");
    expect(stored.lifecycleHolds).toContain("manual");
    expect(response.body.agent?.status).toBe(stored.status);

    const wake = await request(app).post(`/api/agents/${agentId}/wakeup`).send({
      source: "on_demand",
      reason: "start_paused_check",
    });
    expect(wake.status, JSON.stringify(wake.body)).toBe(409);
    expect(wake.body.details?.reason).toBe("paused");
    expect(await runsForAgent(agentId)).toEqual([]);

    await request(app).post(`/api/agents/${agentId}/resume`).send({}).expect(200);
    await worker.process(agentId);
    const resumed = await storedAgent(agentId);
    expect(resumed).toMatchObject({ status: "idle", lifecycleState: "ready" });
  });

  it("control: a hire without the ask still stores idle after setup", async () => {
    const companyId = await seedCompany(false);
    const app = createApp(db, boardActor());
    const response = await request(app).post(`/api/companies/${companyId}/agent-hires`).send({
      name: "Default teammate",
      role: "engineer",
      adapterType: "process",
      adapterConfig: {},
    });
    expect(response.status, JSON.stringify(response.body)).toBe(201);
    const agentId = response.body.agent?.id as string;
    const worker = startLifecycleWorker();
    await worker.process(agentId);
    expect(await storedAgent(agentId)).toMatchObject({ status: "idle", lifecycleState: "ready" });
  });

  it("control: a hire under approval still stores pending_approval and then idle", async () => {
    const companyId = await seedCompany(true);
    const app = createApp(db, boardActor());
    const response = await request(app).post(`/api/companies/${companyId}/agent-hires`).send({
      name: "Approval teammate",
      role: "engineer",
      adapterType: "process",
      adapterConfig: {},
    });
    expect(response.status, JSON.stringify(response.body)).toBe(201);
    const agentId = response.body.agent?.id as string;
    const approvalId = response.body.approval?.id as string;
    expect(response.body.agent?.status).toBe("pending_approval");
    expect(approvalId).toBeTruthy();

    const worker = startLifecycleWorker();
    await worker.process(agentId);
    expect((await storedAgent(agentId)).status).toBe("pending_approval");

    await request(app).post(`/api/approvals/${approvalId}/approve`).send({ decisionNote: "ok" }).expect(200);
    await worker.process(agentId);
    expect(await storedAgent(agentId)).toMatchObject({ status: "idle", lifecycleState: "ready" });
  });

  it("keeps the start-paused ask through the hire approval path", async () => {
    const companyId = await seedCompany(true);
    const app = createApp(db, boardActor());
    const response = await request(app).post(`/api/companies/${companyId}/agent-hires`).send({
      name: "Approval paused teammate",
      role: "engineer",
      adapterType: "process",
      adapterConfig: {},
      startPaused: true,
    });
    expect(response.status, JSON.stringify(response.body)).toBe(201);
    const agentId = response.body.agent?.id as string;
    const approvalId = response.body.approval?.id as string;
    expect(response.body.agent?.status).toBe("pending_approval");
    expect(approvalId).toBeTruthy();

    const worker = startLifecycleWorker();
    await request(app).post(`/api/approvals/${approvalId}/approve`).send({ decisionNote: "ok" }).expect(200);
    await worker.process(agentId);
    const stored = await storedAgent(agentId);
    expect(stored.status).toBe("paused");
    expect(stored.lifecycleState).toBe("paused");
    expect(stored.lifecycleHolds).toContain("manual");

    const wake = await request(app).post(`/api/agents/${agentId}/wakeup`).send({
      source: "on_demand",
      reason: "approved_start_paused_check",
    });
    expect(wake.status, JSON.stringify(wake.body)).toBe(409);
    expect(wake.body.details?.reason).toBe("paused");
    expect(await runsForAgent(agentId)).toEqual([]);

    await request(app).post(`/api/agents/${agentId}/resume`).send({}).expect(200);
    await worker.process(agentId);
    expect(await storedAgent(agentId)).toMatchObject({ status: "idle", lifecycleState: "ready" });
  });
});
