// A new agent that cannot start until a person gives it an AI connection. Before the fix the hire answered 201 and said
// nothing: an agent on a personal connection told its person that the hire worked, and the new agent never started.
// Real PostgreSQL and the real hire and create routes, with nothing of the server replaced. Fixtures only outside it:
// the gateway's model list (a local HTTP server) and an installed native Pi provider pack (files in a temporary folder).
import { createHash, randomUUID } from "node:crypto";
import { createServer, type Server } from "node:http";
import { mkdir, mkdtemp, realpath, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { and, eq } from "drizzle-orm";
import { agents, authUsers, companies, companyMemberships, createDb, environments, heartbeatRuns, plugins, principalPermissionGrants, toolConnectionInstalls, toolConnections } from "@paperclipai/db";
import type { AiConnectionPoolMember, PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { agentRoutes } from "../routes/agents.js";
import { errorHandler } from "../middleware/index.js";
import { accessService } from "../services/access.js";
import { aiConnectionRouterService } from "../services/ai-connection-router.js";
import { aiConnectionService } from "../services/ai-connections.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { secretService } from "../services/secrets.js";
import { canonicalProviderPackJson } from "../services/native-runtime/remote-provider-pack-verification.js";
import { PROVIDER_PACK_COMPATIBILITY } from "../vendor/paperclip-runner/index.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
const MODEL = "claude-opus-5-5";
const ROUTES = ["agent-hires", "agents"] as const;

describe.skipIf(!support.supported)("a new agent without a usable AI connection", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let gateway: Server;
  let gatewayUrl: string;

  /** An installed Pi-only provider pack, enough for the server to read that the native Pi driver is available. */
  async function providerPack(root: string) {
    const sha = (value: string) => `sha256:${createHash("sha256").update(value).digest("hex")}`;
    for (const folder of ["pi-runtime", "pi-resources", "dist/cli"]) await mkdir(path.join(root, folder), { recursive: true });
    await writeFile(path.join(root, "dist/cli/pi-rpc-command.sh"), "#!/bin/sh\nexit 1\n", { mode: 0o755 });
    const artifact = (file: string) => ({ path: file, sha256: sha(file) });
    const payload = { compatibility: { pi_rpc: PROVIDER_PACK_COMPATIBILITY.pi_rpc }, pins: { nodeMinimum: "24.11.0" },
      target: { platform: process.platform, architecture: process.arch }, runnerSourceRevision: "a".repeat(40), distDigest: sha("dist"),
      pi_rpc: { version: "fixture", runtime: artifact("pi-runtime"), resources: artifact("pi-resources") },
      artifacts: { nodeCommand: artifact("node_modules/node/bin/node"), productionLock: artifact("pnpm-lock.yaml") } };
    await writeFile(path.join(root, "provider-pack.json"), JSON.stringify({ schema: "paperclip-runner/remote-provider-pack/v1",
      payload, digest: sha(canonicalProviderPackJson(payload)) }));
    return root;
  }

  beforeAll(async () => {
    const home = await realpath(await mkdtemp(path.join(os.tmpdir(), "new-agent-no-connection-")));
    vi.stubEnv("PAPERCLIP_HOME", home);
    vi.stubEnv("PAPERCLIP_INSTANCE_ID", "new-agent-no-connection");
    vi.stubEnv("PAPERCLIP_IN_WORKTREE", "false");
    vi.stubEnv("PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH", await providerPack(path.join(home, "provider-pack")));
    gateway = createServer((_req, res) => {
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ data: [{ id: MODEL }] }));
    });
    await new Promise<void>(resolve => gateway.listen(0, "127.0.0.1", resolve));
    gatewayUrl = `http://127.0.0.1:${(gateway.address() as { port: number }).port}/v1/`;
    database = await startEmbeddedPostgresTestDatabase("new-agent-no-connection-db-");
    db = createDb(database.connectionString);
  }, 90_000);

  afterAll(async () => {
    gateway?.closeAllConnections();
    gateway?.close();
    await db?.$client.end();
    await database?.cleanup();
    vi.unstubAllEnvs();
  });

  /** A company whose person, Robin, has no default account, and a manager agent on the given kind of connection. */
  async function fixture(managerOn: "personal" | "shared") {
    const companyId = randomUUID(), managerId = randomUUID(), userId = `owner-${companyId}`;
    await db.insert(authUsers).values({ id: userId, name: "Robin", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "No connection fixture", issuePrefix: `N${companyId.slice(0, 7)}`, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner", status: "active" });
    await db.insert(principalPermissionGrants).values(["agents:create", "agents:configure"].map(permissionKey =>
      ({ companyId, principalType: "user" as const, principalId: userId, permissionKey })));
    const account = await aiConnectionService(db).save(companyId, userId, {
      provider: "anthropic", method: "api_key", ownership: managerOn, name: "Gateway", apiKey: "fixture", agentIds: [], allAgents: true,
      routing: { kind: "gateway", protocol: "messages", auth: "bearer", baseUrl: gatewayUrl, models: [{ id: MODEL }] },
    }, "fixture");
    const binding = { provider: "anthropic", method: "api_key", mode: managerOn === "shared" ? "shared" : "delegated", ...account } as const;
    await db.insert(agents).values({ id: managerId, companyId, name: "Manager", role: "ceo", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: `paperclip/${MODEL}`, piRpcThinkingLevel: "medium" }, runtimeConfig: { aiConnection: binding } });
    await accessService(db).ensureMembership(companyId, "agent", managerId, "member", "active");
    await db.insert(principalPermissionGrants).values(["tools:manage_profiles", "agents:configure"].map(permissionKey =>
      ({ companyId, principalType: "agent" as const, principalId: managerId, permissionKey })));
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId: managerId, status: "running", responsibleUserId: userId }).returning();
    const app = (actor: object) => {
      const server = express(); server.use(express.json());
      server.use((req, _res, next) => { req.actor = actor as typeof req.actor; next(); });
      server.use("/api", agentRoutes(db)); server.use(errorHandler);
      return server;
    };
    const asAgent = app({ type: "agent", agentId: managerId, companyId, runId: run!.id, source: "agent_jwt", onBehalfOfUserId: userId,
      onBehalfOfMemberships: [{ companyId, membershipRole: "owner", status: "active" }] });
    const asPerson = app({ type: "board", userId, companyIds: [companyId], source: "session" });
    return { companyId, managerId, userId, binding, asAgent, asPerson };
  }
  type Fixture = Awaited<ReturnType<typeof fixture>>;

  const PI = { adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: `paperclip/${MODEL}`, piRpcThinkingLevel: "medium" } };
  const CLAUDE = { adapterType: "claude_local" };
  async function add(f: Fixture, route: (typeof ROUTES)[number], body: Record<string, unknown>, as = f.asAgent, expected = 201) {
    const response = await request(as).post(`/api/companies/${f.companyId}/${route}`).send({ name: "Helper", role: "engineer", ...body });
    expect(response.status, JSON.stringify(response.body)).toBe(expected);
    return (response.body.agent ?? response.body) as { id: string; runtimeConfig: Record<string, unknown>; configurationWarnings?: { code: string; field: string; message: string }[] };
  }
  const defaultAccount = (f: Fixture) => aiConnectionService(db).save(f.companyId, f.userId, { provider: "anthropic", method: "api_key",
    ownership: "personal", name: "Own account", apiKey: "fixture", agentIds: [], allAgents: false }, "fixture");

  it.each(ROUTES)("%s: a native Pi agent hired from a personal connection says it has none, and doesn't get that one", async route => {
    const f = await fixture("personal");
    const agent = await add(f, route, PI);
    expect(agent.configurationWarnings).toEqual([{ code: "ai_connection_missing", field: "runtimeConfig.aiConnection", message: expect.any(String) }]);
    const { message } = agent.configurationWarnings![0]!;
    for (const part of ["can't start yet", "has no AI connection", "never passed on", "Robin has to", `/agents/${agent.id}/runtime`]) expect(message).toContain(part);
    expect(agent.runtimeConfig.aiConnection).toBeUndefined();
    expect(await db.select().from(toolConnectionInstalls).where(and(eq(toolConnectionInstalls.companyId, f.companyId), eq(toolConnectionInstalls.targetId, agent.id)))).toEqual([]);
  });

  it.each(ROUTES)("%s: an agent on the person's default account says that there is none, until there is one", async route => {
    const f = await fixture("personal");
    const agent = await add(f, route, CLAUDE);
    expect(agent.runtimeConfig.aiConnection).toEqual({ provider: "anthropic", method: "api_key", mode: "responsible_user" });
    expect(agent.configurationWarnings?.map(warning => warning.code)).toEqual(["ai_connection_missing"]);
    expect(agent.configurationWarnings![0]!.message).toContain("the default Claude account of Robin, who has none");
    const account = await defaultAccount(f);
    expect((await add(f, route, { ...CLAUDE, name: "Second helper" })).configurationWarnings).toBeUndefined();
    await db.update(toolConnections).set({ healthStatus: "error" }).where(eq(toolConnections.id, account.connectionId));
    expect((await add(f, route, { ...CLAUDE, name: "Third helper" })).configurationWarnings?.[0]?.message).toContain("needs to be reconnected");
  });

  it("says it again when the same run repeats the hire", async () => {
    const f = await fixture("personal");
    const first = await add(f, "agent-hires", PI);
    const again = await add(f, "agent-hires", PI, f.asAgent, 200);
    expect(again.id).toBe(first.id);
    expect(first.configurationWarnings?.map(warning => warning.code)).toEqual(["ai_connection_missing"]);
    expect(again.configurationWarnings).toEqual(first.configurationWarnings);
  });

  it("tells a person too who adds a native Pi agent without a connection", async () => {
    const f = await fixture("shared");
    const [warning] = (await add(f, "agents", PI, f.asPerson)).configurationWarnings ?? [];
    expect(warning?.message).toContain("has no AI connection");
    expect(warning?.message).not.toContain("hiring agent");
  });

  it.each(ROUTES)("%s: no warning on a shared connection", async route => {
    const f = await fixture("shared");
    const agent = await add(f, route, PI);
    expect(agent.runtimeConfig.aiConnection).toEqual(f.binding);
    expect(agent.configurationWarnings).toBeUndefined();
  });

  it.each(ROUTES)("%s: no warning on a pool of connections", async route => {
    const f = await fixture("personal");
    await instanceSettingsService(db).updateExperimental({ enableAiConnectionRouters: true });
    const pluginKey = `fixture.pool-${f.companyId}`;
    const manifest: PaperclipPluginManifestV1 = { id: pluginKey, apiVersion: 1, version: "0.1.0", displayName: "Pool", description: "Fixture", author: "Tests",
      categories: ["connector"], capabilities: ["ai.connections.route"], aiConnectionRouter: { name: "Pool", description: "Fixture" }, entrypoints: { worker: "worker.js" } };
    await db.insert(plugins).values({ pluginKey, packageName: pluginKey, version: "0.1.0", manifestJson: manifest, status: "ready" });
    const account = await aiConnectionService(db).save(f.companyId, f.userId, { provider: "openai", method: "api_key", ownership: "personal",
      name: "Pool member", apiKey: "fixture", agentIds: [], allAgents: true }, "fixture");
    const member: AiConnectionPoolMember = { id: randomUUID(), binding: { ...account, provider: "openai", method: "api_key", mode: "delegated" }, profile: { provider: "codex", model: "gpt-5.6-sol" } };
    const pool = await aiConnectionRouterService(db).save(pluginKey, { companyId: f.companyId, config: { name: "Pool", enabled: true, mode: "round_robin", thresholdPercent: 90, members: [member] } }, f.userId);
    await db.update(agents).set({ runtimeConfig: { aiConnection: { mode: "router", connectionId: pool.id } } }).where(eq(agents.id, f.managerId));
    const agent = await add(f, route, { adapterType: "codex_local" });
    expect(agent.runtimeConfig.aiConnection).toEqual({ mode: "router", connectionId: pool.id });
    expect(agent.configurationWarnings).toBeUndefined();
  });

  it("no warning for a native Pi agent with its own sign-in, in its settings or its environment's", async () => {
    const f = await fixture("personal");
    const secret = await secretService(db).create(f.companyId, { name: "Own key", provider: "local_encrypted", value: "fixture" });
    const key = { ANTHROPIC_API_KEY: { type: "secret_ref", secretId: secret.id } };
    const pi = (env?: object) => ({ ...PI, adapterConfig: { ...PI.adapterConfig, model: `anthropic/${MODEL}`, ...(env ? { env } : {}) } });
    expect((await add(f, "agents", pi(key), f.asPerson)).configurationWarnings).toBeUndefined();
    // Another tool's key is no sign-in for the model.
    const other = { EXA_API_KEY: { type: "secret_ref", secretId: secret.id } };
    expect((await add(f, "agents", { ...pi(other), name: "Tool key" }, f.asPerson)).configurationWarnings?.[0]?.code).toBe("ai_connection_missing");
    const [environment] = await db.update(environments).set({ envVars: key }).where(eq(environments.driver, "local")).returning();
    const inherited = await add(f, "agents", { ...pi(), name: "Signed-in environment", defaultEnvironmentId: environment!.id }, f.asPerson)
      .finally(() => db.update(environments).set({ envVars: {} }).where(eq(environments.driver, "local")));
    expect(inherited.configurationWarnings).toBeUndefined();
  });
});
