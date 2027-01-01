// test-budget:allow-standalone-db: real hires, lifecycle steps and runs, read through the routes and the agent's own tools
// A new hire has status "paused" while it is set up and checked. An agent that read only that told its person that
// somebody had to resume the hire, and the hire's task said the same. The hire started by itself a minute later.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { agentWakeupRequests, agents, companies, companyMemberships, createDb, heartbeatRuns, issues, principalPermissionGrants, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { configureAgentLifecycle } from "../services/agent-lifecycle.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { taskInterruptionPresentation } from "../services/task-interruption-presentation.js";

const support = await getEmbeddedPostgresTestSupport();
type Check = "going_on" | "stopped";

(support.supported ? describe : describe.skip)("a hire in its setup check is not paused", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  let check: Check = "going_on";
  const companyId = randomUUID(), smartyId = randomUUID(), smartyTaskId = randomUUID(), smartyRunId = randomUUID();
  const workers: Array<{ stop(): Promise<void> }> = [];
  let app: express.Express;
  let taskNumber = 1;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-hire-in-check-");
    db = createDb(database.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Hire check", issuePrefix: "HIC", issueCounter: 100 });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "board", membershipRole: "owner" });
    await db.insert(principalPermissionGrants).values({ companyId, principalType: "user", principalId: "board", permissionKey: "agents:create" });
    await db.insert(agents).values({ id: smartyId, companyId, name: "Smarty", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex" }, runtimeConfig: {}, status: "running" });
    await db.insert(issues).values({ id: smartyTaskId, companyId, issueNumber: 1, identifier: "HIC-1", title: "Hire a worker",
      status: "in_progress", workMode: "standard", assigneeAgentId: smartyId });
    await db.insert(heartbeatRuns).values({ id: smartyRunId, companyId, agentId: smartyId, status: "running", runtimeMode: "native",
      nativeIssueId: smartyTaskId, invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId: smartyTaskId } });
    await db.update(issues).set({ executionRunId: smartyRunId }).where(eq(issues.id, smartyTaskId));
    const people: Record<string, Express.Request["actor"]> = {
      board: { type: "board", source: "session", userId: "board", companyIds: [companyId],
        memberships: [{ companyId, membershipRole: "owner", status: "active" }] },
      agent: { type: "agent", agentId: smartyId, companyId, runId: smartyRunId, source: "agent_jwt" },
    };
    app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = people[String(req.headers["x-test-reader"] ?? "board")]!; next(); });
    app.use("/api", agentRoutes(db));
    app.use(errorHandler);
  }, 90_000);
  afterEach(async () => { check = "going_on"; for (const worker of workers.splice(0)) await worker.stop(); });
  afterAll(async () => { await database?.cleanup(); });

  async function hire() {
    const response = await request(app).post(`/api/companies/${companyId}/agents`).send({ name: `Worker ${randomUUID()}`, adapterType: "process" });
    expect(response.status, JSON.stringify(response.body)).toBe(201);
    const id = response.body.id as string;
    const worker = configureAgentLifecycle(db, {
      requiredPluginIds: async () => [], runPlugin: async () => "complete",
      runHost: async agent => {
        if (agent.lifecycleState !== "verifying") return "complete";
        if (check === "stopped") throw Object.assign(new Error("No model"), { code: "harness_model_unavailable" });
        return "pending";
      },
    });
    workers.push(worker);
    return { id, hired: response.body, step: () => worker.process(id) };
  }
  /** Everything that can tell an agent or a person about this hire. */
  async function read(id: string) {
    const detail = async (reader: string) => (await request(app).get(`/api/agents/${id}`).set("x-test-reader", reader)).body;
    const list = async (reader: string) => (await request(app).get(`/api/companies/${companyId}/agents`).set("x-test-reader", reader)).body
      .find((agent: { id: string }) => agent.id === id);
    const tools = new PaperclipRunnerToolAuthority(db, { companyId, agentId: smartyId, issueId: smartyTaskId, runId: smartyRunId });
    const tool = async (name: string, input: Record<string, unknown>) =>
      await tools.execute({ tool: name, callId: randomUUID(), arguments: input }) as Record<string, any>;
    return {
      rest: [await detail("board"), await detail("agent"), await list("board"), await list("agent")],
      tools: [(await tool("get_agent", { actorId: id })).actor,
        (await tool("list_agents", { limit: 200 })).actors.find((actor: { id: string }) => actor.id === id)],
    };
  }
  async function taskOf(agentId: string, state: "queued" | "refused") {
    const number = ++taskNumber;
    const [issue] = await db.insert(issues).values({ companyId, issueNumber: number, identifier: `HIC-${number}`, title: "First task",
      status: "todo", workMode: "standard", assigneeAgentId: agentId }).returning();
    if (state === "queued") await db.insert(heartbeatRuns).values({ companyId, agentId, status: "queued", invocationSource: "assignment",
      triggerDetail: "system", issueId: issue!.id, contextSnapshot: { issueId: issue!.id } });
    else await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "assignment", status: "skipped",
      reason: "budget.blocked", payload: { issueId: issue!.id } });
    return () => taskInterruptionPresentation(db, issue!);
  }

  it("says that the hire is being checked and starts by itself, and its task waits for nobody", async () => {
    const { id, hired, step } = await hire();
    expect(hired).toMatchObject({ status: "paused", lifecycleState: "preparing", setupNotice: { state: "checking" } });
    const queued = await taskOf(id, "queued"), refused = await taskOf(id, "refused");
    await step();
    expect((await db.select().from(agents).where(eq(agents.id, id)))[0]).toMatchObject({ lifecycleState: "verifying", status: "paused" });
    const seen = await read(id);
    for (const agent of seen.rest) {
      expect.soft(agent.setupNotice).toMatchObject({ state: "checking", message: expect.stringContaining("nobody has to resume it") });
      expect.soft(agent).not.toHaveProperty("lifecycleOperation");
    }
    for (const actor of seen.tools) expect.soft(actor).toMatchObject({ status: "setting_up", setupNotice: expect.stringContaining("starts by itself") });
    for (const task of [queued, refused]) expect.soft(await task()).toMatchObject({ responsibility: "system", state: "working",
      userAction: null, retryWait: { reason: "agent_setup_pending", message: expect.stringContaining("starts by itself") } });
  }, 60_000);

  it("asks for a repair or Retry now, not for Resume, once the check has stopped", async () => {
    check = "stopped";
    const { id, step } = await hire();
    const queued = await taskOf(id, "queued");
    await step();
    const seen = await read(id);
    for (const agent of seen.rest) {
      expect.soft(agent.setupNotice).toMatchObject({ state: "stopped", message: expect.stringContaining("Retry now") });
      expect.soft(agent).not.toHaveProperty("lifecycleOperation");
    }
    for (const actor of seen.tools) expect.soft(actor).toMatchObject({ status: "setup_stopped", setupNotice: expect.stringContaining("Retry now") });
    expect.soft(await queued()).toMatchObject({ responsibility: "user", state: "waiting_for_user", userAction: "agent_setup",
      retryWait: { reason: "agent_setup_stopped", message: expect.stringContaining("Retry now") } });
  }, 60_000);

  it("still says paused, with Resume, when somebody paused the hire during its check", async () => {
    const { id, step } = await hire();
    const queued = await taskOf(id, "queued");
    await step();
    expect((await request(app).post(`/api/agents/${id}/pause`).send({})).status).toBe(200);
    for (let phase = 0; phase < 2; phase++) {
      const seen = await read(id);
      for (const agent of [...seen.rest, ...seen.tools]) {
        expect.soft(agent.status).toBe("paused");
        expect.soft(agent).not.toHaveProperty("setupNotice");
      }
      expect.soft(await queued()).toMatchObject({ responsibility: "user", state: "waiting_for_user", userAction: "resume" });
      await db.update(heartbeatRuns).set({ status: "queued" }).where(eq(heartbeatRuns.agentId, id));
      await step();
    }
    expect((await db.select().from(agents).where(eq(agents.id, id)))[0]).toMatchObject({ lifecycleState: "paused", pauseReason: "manual" });
  }, 60_000);
});
