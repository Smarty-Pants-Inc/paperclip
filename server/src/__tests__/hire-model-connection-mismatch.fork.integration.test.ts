// A hire whose model its bound gateway connection does not serve. Before the fix the hire was accepted with no
// warning; lifecycle verification then failed and held the agent in "verifying", and the scheduler kept the new
// hire's first task queued with nothing recorded (heartbeat/queue.ts: isAgentAwaitingSetup).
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
import { and, eq } from "drizzle-orm";
import { agents, approvals, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues, principalPermissionGrants, toolConnectionInstalls } from "@paperclipai/db";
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

describe.skipIf(!support.supported)("hire with a model the bound gateway connection does not serve", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  const gateways: Server[] = [];
  const served = new Map<string, string[]>();
  const manager = { isRunning: () => false, call: vi.fn(async () => { throw new Error("no plugins in this fixture"); }) } as unknown as PluginWorkerManager;

  async function gateway(models: string[], list: "served" | "unavailable" | "silent" = "served") {
    const server = createServer((req, res) => {
      if (req.url?.endsWith("/models")) {
        if (list === "silent") return; // never answers: the check's time limit ends the request
        if (list === "unavailable") { res.writeHead(503); res.end(); return; }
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
    home = await realpath(await mkdtemp(path.join(os.tmpdir(), "hire-model-mismatch-")));
    vi.stubEnv("PAPERCLIP_HOME", home);
    vi.stubEnv("PAPERCLIP_INSTANCE_ID", "hire-model-mismatch");
    vi.stubEnv("PAPERCLIP_IN_WORKTREE", "false");
    database = await startEmbeddedPostgresTestDatabase("hire-model-mismatch-db-");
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
    // A connection of the given models that is installed for nobody but `installedFor`.
    const connect = async (input: { models: string[]; ownership: "personal" | "shared"; installedFor?: string[] | "all";
      list?: "served" | "unavailable" | "silent" }) => {
      const account = await aiConnectionService(db).save(companyId, userId, {
        provider: "anthropic", method: "api_key", ownership: input.ownership, name: `Gateway ${randomUUID().slice(0, 8)}`,
        apiKey: "fixture-anthropic", allAgents: input.installedFor === "all",
        agentIds: Array.isArray(input.installedFor) ? input.installedFor : [],
        routing: { kind: "gateway", protocol: "messages", auth: "bearer", baseUrl: await gateway(input.models, input.list),
          models: input.models.map(id => ({ id })) },
      }, "fixture-anthropic");
      served.set(account.connectionId, input.models);
      return { provider: "anthropic", method: "api_key", mode: input.ownership === "shared" ? "shared" : "delegated", ...account } as const;
    };
    return { companyId, managerId, userId, anthropic, openai, asAgent, asBoard, connect };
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

  const installsOf = async (f: Fixture, connectionId: string) => (await db.select({ targetType: toolConnectionInstalls.targetType,
    targetId: toolConnectionInstalls.targetId }).from(toolConnectionInstalls).where(and(
    eq(toolConnectionInstalls.companyId, f.companyId), eq(toolConnectionInstalls.connectionId, connectionId))));
  const agentIds = async (f: Fixture) => (await db.select({ id: agents.id }).from(agents).where(eq(agents.companyId, f.companyId))).map(row => row.id);

  /** Each way a new agent gets its connection, as a fixture: who asks, and the binding it sends (none when inherited). */
  const KINDS = {
    "installed for all agents": async (f: Fixture, models: string[], list?: "unavailable" | "silent") =>
      ({ actor: f.asAgent, binding: await f.connect({ models, ownership: "personal", installedFor: "all", list }) }),
    "personal, installed by the hire": async (f: Fixture, models: string[], list?: "unavailable" | "silent") =>
      ({ actor: f.asAgent, binding: await f.connect({ models, ownership: "personal", list }) }),
    "shared, installed by the hire": async (f: Fixture, models: string[], list?: "unavailable" | "silent") =>
      ({ actor: f.asBoard, binding: await f.connect({ models, ownership: "shared", list }) }),
    // A hire inherits its manager's company-shared connection (a personal selection is not inherited).
    "inherited from the hiring agent": async (f: Fixture, models: string[], list?: "unavailable" | "silent") => {
      const binding = await f.connect({ models, ownership: "shared", installedFor: "all", list });
      await db.update(agents).set({ runtimeConfig: { aiConnection: binding } }).where(and(eq(agents.companyId, f.companyId), eq(agents.id, f.managerId)));
      return { actor: f.asAgent, binding, inherited: true };
    },
  };
  const ROUTES = { hire: "agent-hires", create: "agents" };
  const EACH = Object.keys(KINDS).flatMap(kind => Object.keys(ROUTES).map(route => [kind, route] as [keyof typeof KINDS, keyof typeof ROUTES]));

  const add = (f: Fixture, route: keyof typeof ROUTES, chosen: { actor: express.Express; binding: unknown; inherited?: boolean }, model: string) =>
    request(chosen.actor).post(`/api/companies/${f.companyId}/${ROUTES[route]}`).send({ name: `New ${randomUUID().slice(0, 8)}`, role: "engineer",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model, piRpcThinkingLevel: "medium" },
      ...(chosen.inherited ? {} : { runtimeConfig: { aiConnection: chosen.binding } }) });

  it.each(EACH)("refuses a wrong model and saves nothing: connection %s, %s route", async (kind, route) => {
    const f = await fixture();
    const chosen = await KINDS[kind](f, ANTHROPIC_MODELS);
    const before = { agents: await agentIds(f), installs: await installsOf(f, chosen.binding.connectionId) };
    const response = await add(f, route, chosen, OPENAI_MODEL);
    expect(response.status, JSON.stringify(response.body)).toBe(422);
    expect(response.body.error).toContain(`"${OPENAI_MODEL}"`);
    for (const id of ANTHROPIC_MODELS) expect(response.body.error).toContain(`paperclip/${id}`);
    expect(await agentIds(f)).toEqual(before.agents);
    expect(await installsOf(f, chosen.binding.connectionId)).toEqual(before.installs);
  });

  it.each(EACH)("takes a served model and installs the connection: %s, %s route", async (kind, route) => {
    const f = await fixture();
    const chosen = await KINDS[kind](f, ANTHROPIC_MODELS);
    const response = await add(f, route, chosen, "paperclip/claude-haiku-5-5");
    expect(response.status, JSON.stringify(response.body)).toBe(201);
    const agentId = (response.body.agent?.id ?? response.body.id) as string;
    expect(await installsOf(f, chosen.binding.connectionId)).toContainEqual(
      kind === "installed for all agents" || kind === "inherited from the hiring agent"
        ? { targetType: "company", targetId: f.companyId } : { targetType: "agent", targetId: agentId });
    const [saved] = await db.select({ runtimeConfig: agents.runtimeConfig }).from(agents).where(and(eq(agents.companyId, f.companyId), eq(agents.id, agentId)));
    expect(saved!.runtimeConfig.aiConnection).toMatchObject({ connectionId: chosen.binding.connectionId });
  });

  it.each(Object.keys(ROUTES) as (keyof typeof ROUTES)[])("names the served model under the prefix a %s request must send, also past the list's limit", async route => {
    const f = await fixture();
    const many = Array.from({ length: 24 }, (_, index) => `other-model-${index + 1}`);
    const chosen = await KINDS["personal, installed by the hire"](f, [...many, "claude-haiku-5-5"]);
    const response = await add(f, route, chosen, "anthropic/claude-haiku-5-5");
    expect(response.status, JSON.stringify(response.body)).toBe(422);
    expect(response.body.error).toContain('"anthropic/claude-haiku-5-5"');
    expect(response.body.error).toContain("paperclip/claude-haiku-5-5");
    expect(response.body.error.match(/paperclip\//g)).toHaveLength(20);
    expect(response.body.error).toContain("and 5 more");
  });

  it("refuses a hire that would wait for approval before any approval is asked for", async () => {
    const f = await fixture();
    await db.update(companies).set({ requireBoardApprovalForNewAgents: true }).where(eq(companies.id, f.companyId));
    const chosen = await KINDS["personal, installed by the hire"](f, ANTHROPIC_MODELS);
    const response = await add(f, "hire", chosen, OPENAI_MODEL);
    expect(response.status, JSON.stringify(response.body)).toBe(422);
    expect(await agentIds(f)).toEqual([f.managerId]);
    expect(await db.select({ id: approvals.id }).from(approvals).where(eq(approvals.companyId, f.companyId))).toEqual([]);
  });

  it.each(["unavailable", "silent"] as const)("lets the model through when the gateway's model list is %s", async list => {
    const f = await fixture();
    for (const route of Object.keys(ROUTES) as (keyof typeof ROUTES)[]) {
      const chosen = await KINDS["personal, installed by the hire"](f, ANTHROPIC_MODELS, list);
      const response = await add(f, route, chosen, OPENAI_MODEL);
      expect(response.status, JSON.stringify(response.body)).toBe(201);
    }
  }, 30_000);

  const readRun = async (runId: string) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!;
  const readAgent = async (agentId: string) => (await db.select().from(agents).where(eq(agents.id, agentId)))[0]!;

  it("refuses the hire, naming the model its connection does not serve", async () => {
    const f = await fixture();
    const response = await hire(f, f.anthropic.binding, "Mismatched hire");
    expect(response.status, JSON.stringify(response.body)).toBe(422);
    expect(response.body.error).toContain(OPENAI_MODEL);
    expect(await db.select({ id: agents.id }).from(agents).where(eq(agents.companyId, f.companyId))).toHaveLength(1);
  });

  it("verifies a hire on a connection that serves its model and claims its first task run within one tick", async () => {
    const f = await fixture();
    const hired = await hire(f, f.openai.binding, "Matching hire");
    expect(hired.status, JSON.stringify(hired.body)).toBe(201);
    const agentId = hired.body.agent.id as string;
    await settleLifecycle(agentId);
    expect((await readAgent(agentId)).lifecycleState).toBe("ready");
    const { runId, heartbeat } = await assignAndTick(f, agentId);
    try {
      expect((await readRun(runId)).startedAt).not.toBeNull();
    } finally { await heartbeat.drainActiveRunExecutions(); }
  });

  it("holds an already-saved mismatched agent's run and starts it once the agent moves to a serving connection", async () => {
    const f = await fixture();
    const hired = await hire(f, f.openai.binding, "Rebound hire");
    expect(hired.status, JSON.stringify(hired.body)).toBe(201);
    const agentId = hired.body.agent.id as string;
    // A configuration saved before this check existed: the model on a connection that does not serve it.
    await db.update(agents).set({ runtimeConfig: { ...hired.body.agent.runtimeConfig, aiConnection: f.anthropic.binding } }).where(eq(agents.id, agentId));
    await settleLifecycle(agentId);
    expect(await readAgent(agentId)).toMatchObject({ lifecycleState: "verifying",
      lifecycleOperation: expect.objectContaining({ retryRequired: true, failureCode: "harness_model_unavailable" }) });
    const { runId, heartbeat } = await assignAndTick(f, agentId);
    try {
      expect(await readRun(runId)).toMatchObject({ status: "queued", startedAt: null });
      const current = await readAgent(agentId);
      const patch = await request(f.asBoard).patch(`/api/agents/${agentId}`).send({ runtimeConfig: { ...current.runtimeConfig, aiConnection: f.openai.binding } });
      expect(patch.status, JSON.stringify(patch.body)).toBe(200);
      await settleLifecycle(agentId);
      await heartbeat.resumeQueuedRuns();
      await expect.poll(async () => (await readRun(runId)).startedAt, { timeout: 15_000 }).not.toBeNull();
    } finally { await heartbeat.drainActiveRunExecutions(); }
  });
});
