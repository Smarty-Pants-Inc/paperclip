// RED for the held task's blocker: an agent whose model its bound gateway connection does not serve fails lifecycle
// verification and is held in "verifying"; the scheduler keeps its task run queued (heartbeat/queue.ts:
// isAgentAwaitingSetup) and the task must say why: the model, the connection, and where to fix it.
// Real PostgreSQL, the real hire and agent routes, the real lifecycle driver, verification and queue. Fakes only at
// the boundaries: the gateways (local HTTP servers serving /v1/models), the harness probe (answering as the gateway
// would for the probed model) and the installed native Pi provider pack.
import { randomUUID } from "node:crypto";
import { createServer, type Server } from "node:http";
import { chmod, mkdtemp, readdir, realpath, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { eq } from "drizzle-orm";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues, issueThreadInteractions, principalPermissionGrants } from "@paperclipai/db";
import { executionProjectionForRun } from "../services/execution-projection.js";
import { agentRoutes } from "../routes/agents.js";
import { errorHandler } from "../middleware/index.js";
import { aiConnectionService } from "../services/ai-connections.js";
import { heartbeatService } from "../services/heartbeat.js";
import * as environmentTests from "../services/agent-environment-test.js";
import { configureAgentLifecycle } from "../services/agent-lifecycle.js";
import { createLifecycleDriver } from "../services/agent-lifecycle-driver.js";
import { accessService } from "../services/access.js";
import type { PluginWorkerManager } from "../services/plugin-worker-manager.js";
import * as providerPack from "../services/native-runtime/remote-provider-pack.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
const realEnvironmentTests = environmentTests.agentEnvironmentTestService;

const OPENAI_MODEL = "paperclip/gpt-6.1-sol";
const ANTHROPIC_MODELS = ["claude-opus-5-5", "claude-sonnet-5-5", "claude-haiku-5-5"];
const OPENAI_MODELS = ["gpt-6.1-sol"];

describe.skipIf(!support.supported)("a task held behind a model its agent's connection does not serve", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  const gateways: Server[] = [];
  const served = new Map<string, string[]>();
  const manager = { isRunning: () => false, call: vi.fn(async () => { throw new Error("no plugins in this fixture"); }) } as unknown as PluginWorkerManager;

  async function gateway(models: string[]) {
    const server = createServer((req, res) => {
      if (req.url?.endsWith("/models")) {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ data: models.map(id => ({ id })) }));
        return;
      }
      res.writeHead(404); res.end();
    });
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    gateways.push(server);
    return `http://127.0.0.1:${(server.address() as { port: number }).port}/v1/`;
  }

  beforeAll(async () => {
    home = await realpath(await mkdtemp(path.join(os.tmpdir(), "held-task-blocker-")));
    vi.stubEnv("PAPERCLIP_HOME", home);
    vi.stubEnv("PAPERCLIP_INSTANCE_ID", "held-task-blocker");
    vi.stubEnv("PAPERCLIP_IN_WORKTREE", "false");
    database = await startEmbeddedPostgresTestDatabase("held-task-blocker-db-");
    db = createDb(database.connectionString);
    vi.spyOn(providerPack, "installedNativePiDriverAvailable").mockResolvedValue(true);
    vi.spyOn(environmentTests, "agentEnvironmentTestService").mockImplementation((database, mgr) => ({
      ...realEnvironmentTests(database, mgr),
      resolveAdapterTestExecutionContext: async () => ({ executionTarget: null, environmentName: null, fallbackChecks: [],
        release: async () => {} }) as never,
      testManagedEnvironment: async (adapterType, context, _binding, managed) => {
        const model = String(context.config.model ?? "").replace(/^paperclip\//, "");
        const ok = (served.get(managed.attribution.connectionId) ?? []).includes(model);
        return { adapterType, status: ok ? "pass" : "fail", testedAt: new Date().toISOString(),
          checks: [ok ? { code: "pi_hello_probe_passed", level: "info", message: "Fixture gateway answered" }
            : { code: "pi_hello_probe_model_unavailable", level: "error", message: `model ${model} is not offered by this gateway` }] } as never;
      },
    }));
  }, 90_000);

  afterAll(async () => {
    for (const server of gateways) { server.closeAllConnections(); await new Promise<void>(resolve => server.close(() => resolve())); }
    await db?.$client.end();
    await database?.cleanup();
    vi.unstubAllEnvs();
    // The runtime writes read-only bundle files into this test's own home; make them removable first.
    const writable = async (dir: string): Promise<void> => {
      await chmod(dir, 0o700).catch(() => {});
      for (const entry of await readdir(dir, { withFileTypes: true }).catch(() => [])) {
        const target = path.join(dir, entry.name);
        if (entry.isDirectory()) await writable(target); else await chmod(target, 0o600).catch(() => {});
      }
    };
    if (home) { await writable(home); await rm(home, { recursive: true, force: true }); }
  });

  async function fixture() {
    const companyId = randomUUID(), managerId = randomUUID(), userId = `owner-${companyId}`;
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Gateway hire fixture", issuePrefix: `G${companyId.slice(0, 7)}`, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner", status: "active" });
    await db.insert(principalPermissionGrants).values(["agents:create", "agents:configure"].map(permissionKey =>
      ({ companyId, principalType: "user" as const, principalId: userId, permissionKey })));
    const save = async (provider: "anthropic" | "openai", name: string, models: string[]) => {
      const account = await aiConnectionService(db).save(companyId, userId, {
        provider, method: "api_key", ownership: "personal", name, apiKey: `fixture-${provider}`, agentIds: [], allAgents: true,
        routing: { kind: "gateway", protocol: provider === "anthropic" ? "messages" : "responses", auth: "bearer",
          baseUrl: await gateway(models), models: models.map(id => ({ id })) },
      }, `fixture-${provider}`);
      served.set(account.connectionId, models);
      return { name, account, binding: { provider, method: "api_key", mode: "delegated", ...account } as const };
    };
    const anthropic = await save("anthropic", "Anthropic gateway", ANTHROPIC_MODELS);
    const openai = await save("openai", "OpenAI gateway", OPENAI_MODELS);
    // The hiring agent, on the Anthropic connection.
    await db.insert(agents).values({ id: managerId, companyId, name: "Manager", role: "ceo", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "paperclip/claude-sonnet-5-5", piRpcThinkingLevel: "medium" }, runtimeConfig: { aiConnection: anthropic.binding } });
    await accessService(db).ensureMembership(companyId, "agent", managerId, "member", "active");
    await db.insert(principalPermissionGrants).values(["tools:manage_profiles", "agents:configure"].map(permissionKey =>
      ({ companyId, principalType: "agent" as const, principalId: managerId, permissionKey })));
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId: managerId, status: "running", responsibleUserId: userId }).returning();
    const asAgent = express(); asAgent.use(express.json());
    asAgent.use((req, _res, next) => {
      req.actor = { type: "agent", agentId: managerId, companyId, runId: run!.id, source: "agent_jwt", onBehalfOfUserId: userId,
        onBehalfOfMemberships: [{ companyId, membershipRole: "owner", status: "active" }] };
      next();
    });
    asAgent.use("/api", agentRoutes(db)); asAgent.use(errorHandler);
    const asBoard = express(); asBoard.use(express.json());
    asBoard.use((req, _res, next) => { req.actor = { type: "board", userId, companyIds: [companyId], source: "session" }; next(); });
    asBoard.use("/api", agentRoutes(db)); asBoard.use(errorHandler);
    return { companyId, managerId, userId, anthropic, openai, asAgent, asBoard };
  }
  type Fixture = Awaited<ReturnType<typeof fixture>>;

  const hire = (f: Fixture, binding: Fixture["anthropic"]["binding"], name: string) =>
    request(f.asAgent).post(`/api/companies/${f.companyId}/agent-hires`).send({ name, role: "engineer",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: OPENAI_MODEL, piRpcThinkingLevel: "medium" },
      runtimeConfig: { aiConnection: binding } });

  async function settleLifecycle(agentId: string) {
    const worker = configureAgentLifecycle(db, createLifecycleDriver(db, manager));
    try { await worker.process(agentId); } finally { await worker.stop(); }
  }

  async function assignAndTick(f: Fixture, agentId: string) {
    const [issue] = await db.insert(issues).values({ companyId: f.companyId, title: "First task for the new hire", status: "todo",
      assigneeAgentId: agentId, responsibleUserId: f.userId, createdByUserId: f.userId }).returning();
    const heartbeat = heartbeatService(db, { pluginWorkerManager: manager });
    const run = await heartbeat.invoke(agentId, "assignment", { issueId: issue!.id, wakeReason: "issue_assigned", responsibleUserId: f.userId }, "system");
    expect(run, "the assignment must enqueue a run").not.toBeNull();
    await heartbeat.resumeQueuedRuns(); // one scheduler tick
    return { runId: run!.id, heartbeat };
  }

  const readRun = async (runId: string) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!;

  it("shows a blocker on the task naming the model and the connection, with a fix link, within one scheduler tick", async () => {
    const f = await fixture();
    const hired = await hire(f, f.openai.binding, "Rebound hire");
    expect(hired.status, JSON.stringify(hired.body)).toBe(201);
    const agentId = hired.body.agent.id as string;
    // A configuration saved before the hire-time check existed: the model on a connection that does not serve it.
    await db.update(agents).set({ runtimeConfig: { ...hired.body.agent.runtimeConfig, aiConnection: f.anthropic.binding } }).where(eq(agents.id, agentId));
    await settleLifecycle(agentId);
    const { runId, heartbeat } = await assignAndTick(f, agentId);
    try {
      expect(await readRun(runId)).toMatchObject({ status: "queued", startedAt: null });
      const issueId = String((await readRun(runId)).contextSnapshot?.issueId);
      // What the task shows: its run's execution projection and its thread cards.
      const onTask = JSON.stringify({
        projection: await executionProjectionForRun(db, f.companyId, runId),
        cards: await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, issueId)),
      });
      expect(onTask, "the task must name the model its connection does not serve").toContain(OPENAI_MODEL);
      expect(onTask, "the task must name the connection").toContain(f.anthropic.name);
      expect(onTask, "the task must link to the agent's configuration").toMatch(new RegExp(`/agents/${agentId}`));
    } finally { await heartbeat.drainActiveRunExecutions(); }
  });
});
