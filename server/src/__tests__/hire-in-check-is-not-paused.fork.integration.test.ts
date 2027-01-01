// test-budget:allow-standalone-db: real hires, lifecycle steps and runs, read through the routes and the agent's own tools
// A new hire has status "paused" while it is set up and checked. An agent that read only that told its person that
// somebody had to resume the hire, and the hire's task said the same. The hire started by itself a minute later.
import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agentWakeupRequests, agents, companies, companyMemberships, createDb, heartbeatRuns, issues, principalPermissionGrants, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { configureAgentLifecycle } from "../services/agent-lifecycle.js";
import { createLifecycleDriver } from "../services/agent-lifecycle-driver.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { taskInterruptionPresentation } from "../services/task-interruption-presentation.js";

const support = await getEmbeddedPostgresTestSupport();

(support.supported ? describe : describe.skip)("a hire in its setup check is not paused", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  let folder: string;
  const manager = createPluginWorkerManager();
  const companyId = randomUUID(), smartyId = randomUUID(), smartyTaskId = randomUUID(), smartyRunId = randomUUID();
  const workers: Array<{ stop(): Promise<void> }> = [];
  let app: express.Express;
  let taskNumber = 1;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-hire-in-check-");
    db = createDb(database.connectionString);
    // The AI program of the check: it answers as the real one does, as soon as the file "go" is there.
    folder = await fs.mkdtemp(path.join(os.tmpdir(), "paperclip-hire-in-check-"));
    await fs.writeFile(path.join(folder, "claude"), `#!/bin/sh
case " $* " in *" --version "*) echo "99.0.0 (Claude Code)"; exit;; esac
while [ ! -e "${folder}/go" ]; do sleep 0.1; done
echo '{"type":"assistant","message":{"content":[{"type":"text","text":"hello"}]},"session_id":"test"}'
echo '{"type":"result","subtype":"success","is_error":false,"result":"hello","session_id":"test"}'
`, { mode: 0o755 });
    vi.stubEnv("PATH", `${folder}:${process.env.PATH}`);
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
  const answer = () => fs.writeFile(path.join(folder, "go"), "");
  afterEach(async () => {
    await answer();
    for (const worker of workers.splice(0)) await worker.stop();
    await fs.rm(path.join(folder, "go"), { force: true });
  });
  afterAll(async () => { await manager.stopAll(); await database?.cleanup(); vi.unstubAllEnvs(); await fs.rm(folder, { recursive: true, force: true }); });

  const row = async (id: string) => (await db.select().from(agents).where(eq(agents.id, id)))[0]!;
  async function hire(config: Record<string, unknown>) {
    const response = await request(app).post(`/api/companies/${companyId}/agents`).send({ name: `Worker ${randomUUID()}`, ...config });
    expect(response.status, JSON.stringify(response.body)).toBe(201);
    const id = response.body.id as string;
    const worker = configureAgentLifecycle(db, createLifecycleDriver(db, manager));
    workers.push(worker);
    return { id, hired: response.body, setup: () => worker.process(id) };
  }
  /** A hire whose check is going on right now, in the real adapter. */
  async function hireInCheck() {
    const hired = await hire({ adapterType: "claude_local", runner: "legacy", adapterConfig: { engine: "cli", command: "claude", cwd: folder, env: { ANTHROPIC_API_KEY: "made-up" } } });
    const ended = hired.setup();
    await expect.poll(async () => (await row(hired.id)).lifecycleState, { timeout: 20_000 }).toBe("verifying");
    return { ...hired, ended };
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
    const { id, hired, ended } = await hireInCheck();
    expect(hired).toMatchObject({ status: "paused", lifecycleState: "preparing", setupNotice: { state: "checking" } });
    const queued = await taskOf(id, "queued"), refused = await taskOf(id, "refused");
    const seen = await read(id);
    for (const agent of seen.rest) {
      expect.soft(agent).toMatchObject({ status: "paused", lifecycleState: "verifying",
        setupNotice: { state: "checking", message: expect.stringContaining("nobody has to resume it") } });
      expect.soft(agent).not.toHaveProperty("lifecycleOperation");
    }
    for (const actor of seen.tools) expect.soft(actor).toMatchObject({ status: "setting_up", setupNotice: expect.stringContaining("starts by itself") });
    for (const task of [queued, refused]) expect.soft(await task()).toMatchObject({ responsibility: "system", state: "working",
      userAction: null, retryWait: { reason: "agent_setup_pending", message: expect.stringContaining("starts by itself") } });
    await answer();
    await ended;
    const ready = await read(id);
    for (const agent of [...ready.rest, ...ready.tools]) {
      expect.soft(agent.status).toBe("idle");
      expect.soft(agent).not.toHaveProperty("setupNotice");
    }
  }, 60_000);

  it("asks for a repair or Retry now, not for Resume, once the check has stopped", async () => {
    const { id, setup } = await hire({ adapterType: "process", adapterConfig: { command: "/no/such/command" } });
    const queued = await taskOf(id, "queued");
    await setup();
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
    const { id, setup, ended } = await hireInCheck();
    const queued = await taskOf(id, "queued");
    expect((await request(app).post(`/api/agents/${id}/pause`).send({})).status).toBe(200);
    const saysPaused = async () => {
      const seen = await read(id);
      for (const agent of [...seen.rest, ...seen.tools]) {
        expect.soft(agent.status).toBe("paused");
        expect.soft(agent).not.toHaveProperty("setupNotice");
      }
      expect.soft(await queued()).toMatchObject({ responsibility: "user", state: "waiting_for_user", userAction: "resume" });
    };
    await saysPaused();
    await answer();
    await ended;
    await setup();
    expect(await row(id)).toMatchObject({ lifecycleState: "paused", pauseReason: "manual" });
    await saysPaused();
  }, 60_000);
});
