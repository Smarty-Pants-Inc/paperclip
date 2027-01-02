// A hire whose model its bound gateway connection does not serve. Before the fix the hire was accepted with no
// warning, and the new agent never started: lifecycle verification failed and its first task stayed queued.
// Real PostgreSQL and the real hire and agent routes, with nothing of the server replaced. Fixtures only outside it:
// the gateways (local HTTP servers serving /v1/models) and an installed native Pi provider pack (files in a
// temporary folder, whose identity the server reads as it reads a real one; no case here runs it).
import { createHash, randomUUID } from "node:crypto";
import { createServer, type Server } from "node:http";
import { chmod, mkdir, mkdtemp, readdir, realpath, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { and, eq } from "drizzle-orm";
import { agents, approvals, authUsers, companies, companyMemberships, createDb, environments, heartbeatRuns, principalPermissionGrants, toolConnectionInstalls } from "@paperclipai/db";
import { agentRoutes } from "../routes/agents.js";
import { approvalRoutes } from "../routes/approvals.js";
import { errorHandler } from "../middleware/index.js";
import { aiConnectionService } from "../services/ai-connections.js";
import { accessService } from "../services/access.js";
import { canonicalProviderPackJson } from "../services/native-runtime/remote-provider-pack-verification.js";
import { PROVIDER_PACK_COMPATIBILITY } from "../vendor/paperclip-runner/index.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();

const OPENAI_MODEL = "paperclip/gpt-6.1-sol";
const ANTHROPIC_MODELS = ["claude-opus-5-5", "claude-sonnet-5-5", "claude-haiku-5-5"];

describe.skipIf(!support.supported)("hire with a model the bound gateway connection does not serve", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  const gateways: Server[] = [];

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

  /** An installed Pi-only provider pack, enough for the server to read that the native Pi driver is available. */
  async function providerPack(root: string) {
    const sha = (value: string) => `sha256:${createHash("sha256").update(value).digest("hex")}`;
    for (const folder of ["pi-runtime", "pi-resources", "dist/cli"]) await mkdir(path.join(root, folder), { recursive: true });
    await writeFile(path.join(root, "dist/cli/pi-rpc-command.sh"), "#!/bin/sh\nexit 1\n", { mode: 0o755 });
    const artifact = (file: string) => ({ path: file, sha256: sha(file) });
    const payload = { compatibility: { pi_rpc: PROVIDER_PACK_COMPATIBILITY.pi_rpc }, pins: { nodeMinimum: "24.11.0" },
      target: { platform: process.platform, architecture: process.arch }, runnerSourceRevision: "a".repeat(40), distDigest: sha("dist"),
      pi_rpc: { version: "fixture", runtime: artifact("pi-runtime"), resources: artifact("pi-resources"),
        chatModels: { anthropic: Object.fromEntries(ANTHROPIC_MODELS.map(id => [id, ["medium"]])) } },
      artifacts: { nodeCommand: artifact("node_modules/node/bin/node"), productionLock: artifact("pnpm-lock.yaml") } };
    await writeFile(path.join(root, "provider-pack.json"), JSON.stringify({ schema: "paperclip-runner/remote-provider-pack/v1",
      payload, digest: sha(canonicalProviderPackJson(payload)) }));
    return root;
  }

  beforeAll(async () => {
    home = await realpath(await mkdtemp(path.join(os.tmpdir(), "hire-model-mismatch-")));
    vi.stubEnv("PAPERCLIP_HOME", home);
    vi.stubEnv("PAPERCLIP_INSTANCE_ID", "hire-model-mismatch");
    vi.stubEnv("PAPERCLIP_IN_WORKTREE", "false");
    database = await startEmbeddedPostgresTestDatabase("hire-model-mismatch-db-");
    db = createDb(database.connectionString);
    vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH", await providerPack(path.join(home, "provider-pack")));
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
    const account = await aiConnectionService(db).save(companyId, userId, {
      provider: "anthropic", method: "api_key", ownership: "personal", name: "Anthropic gateway", apiKey: "fixture-anthropic",
      agentIds: [], allAgents: true, routing: { kind: "gateway", protocol: "messages", auth: "bearer",
        baseUrl: await gateway(ANTHROPIC_MODELS), models: ANTHROPIC_MODELS.map(id => ({ id })) },
    }, "fixture-anthropic");
    const anthropic = { provider: "anthropic", method: "api_key", mode: "delegated", ...account } as const;
    // The hiring agent, on the Anthropic connection.
    await db.insert(agents).values({ id: managerId, companyId, name: "Manager", role: "ceo", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "paperclip/claude-sonnet-5-5", piRpcThinkingLevel: "medium" }, runtimeConfig: { aiConnection: anthropic } });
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
    asAgent.use("/api", agentRoutes(db)); asAgent.use("/api", approvalRoutes(db)); asAgent.use(errorHandler);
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
      return { provider: "anthropic", method: "api_key", mode: input.ownership === "shared" ? "shared" : "delegated", ...account } as const;
    };
    return { companyId, managerId, userId, anthropic, asAgent, asBoard, connect };
  }
  type Fixture = Awaited<ReturnType<typeof fixture>>;

  const hire = (f: Fixture, binding: Fixture["anthropic"], name: string) =>
    request(f.asAgent).post(`/api/companies/${f.companyId}/agent-hires`).send({ name, role: "engineer",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: OPENAI_MODEL, piRpcThinkingLevel: "medium" },
      runtimeConfig: { aiConnection: binding } });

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

  it("names only models an agent can work with when the provider pack lists them, and counts the others", async () => {
    const f = await fixture();
    const [local] = await db.select({ id: environments.id }).from(environments).where(eq(environments.driver, "local"));
    const environmentId = local?.id ?? (await db.insert(environments).values({ name: "Local", driver: "local", config: {} }).returning())[0]!.id;
    for (const route of Object.keys(ROUTES) as (keyof typeof ROUTES)[]) {
      const binding = await f.connect({ models: ["gpt-image-2.5", ...ANTHROPIC_MODELS, "gpt-image-2.6"], ownership: "personal" });
      const response = await request(f.asAgent).post(`/api/companies/${f.companyId}/${ROUTES[route]}`).send({ name: "Helper", role: "engineer",
        adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "anthropic/claude-haiku-5-5", piRpcThinkingLevel: "medium" },
        defaultEnvironmentId: environmentId, runtimeConfig: { aiConnection: binding } });
      expect(response.status, JSON.stringify(response.body)).toBe(422);
      expect(response.body.error).toContain("Models it offers: paperclip/claude-haiku-5-5, paperclip/claude-opus-5-5, paperclip/claude-sonnet-5-5 and 2 more.");
    }
  });

  it("checks a hire again that is sent back and submitted with another model", async () => {
    const f = await fixture();
    await db.update(companies).set({ requireBoardApprovalForNewAgents: true }).where(eq(companies.id, f.companyId));
    const chosen = await KINDS["personal, installed by the hire"](f, ANTHROPIC_MODELS);
    const hired = await add(f, "hire", chosen, "paperclip/claude-haiku-5-5");
    expect(hired.status, JSON.stringify(hired.body)).toBe(201);
    const approval = hired.body.approval as { id: string; payload: { adapterConfig: Record<string, unknown> } };
    const revise = () => db.update(approvals).set({ status: "revision_requested" }).where(and(eq(approvals.companyId, f.companyId), eq(approvals.id, approval.id)));
    const resubmit = (model: string) => request(f.asAgent).post(`/api/approvals/${approval.id}/resubmit`)
      .send({ payload: { ...approval.payload, adapterConfig: { ...approval.payload.adapterConfig, model } } });
    const saved = async () => (await db.select().from(approvals).where(and(eq(approvals.companyId, f.companyId), eq(approvals.id, approval.id))))[0]!;
    await revise();
    const wrong = await resubmit(OPENAI_MODEL);
    expect(wrong.status, JSON.stringify(wrong.body)).toBe(422);
    expect(wrong.body.error).toContain("paperclip/claude-opus-5-5");
    expect(await saved()).toMatchObject({ status: "revision_requested", payload: { adapterConfig: { model: "paperclip/claude-haiku-5-5" } } });
    const right = await resubmit("paperclip/claude-opus-5-5");
    expect(right.status, JSON.stringify(right.body)).toBe(200);
    expect(await saved()).toMatchObject({ status: "pending", payload: { adapterConfig: { model: "paperclip/claude-opus-5-5" } } });
  });

  it("refuses the hire, naming the model its connection does not serve", async () => {
    const f = await fixture();
    const response = await hire(f, f.anthropic, "Mismatched hire");
    expect(response.status, JSON.stringify(response.body)).toBe(422);
    expect(response.body.error).toContain(OPENAI_MODEL);
    expect(await db.select({ id: agents.id }).from(agents).where(eq(agents.companyId, f.companyId))).toHaveLength(1);
  });
});
