import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, toolConnectionInstalls, toolProfileBindings, toolProfiles, userCompanyPreferences } from "@paperclipai/db";
import { and, eq } from "drizzle-orm";
import { toolAccessRoutes } from "../routes/tool-access.js";
import { errorHandler } from "../middleware/index.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// Who may use a connection when the page (or an API caller) sends no choice of agents. A person's own sign-in used to be
// opened to every agent in the organization; it now starts with that person's primary agent, or with nobody.
describe("the server's own default for who may use a new sign-in (fork)", () => {
  let fixture: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let keyDir: string;
  let provider: Server;
  let origin: string;

  beforeAll(async () => {
    keyDir = await mkdtemp(join(tmpdir(), "own-sign-in-default-"));
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", join(keyDir, "key"));
    vi.stubEnv("PAPERCLIP_PUBLIC_URL", "http://127.0.0.1:3100");
    vi.stubEnv("PAPERCLIP_TOOL_OAUTH_CLIENT_ID", "");
    vi.stubEnv("PAPERCLIP_TOOL_OAUTH_CLIENT_SECRET", "");
    fixture = await startEmbeddedPostgresTestDatabase("own-sign-in-default-");
    db = createDb(fixture.connectionString);
    // The outside service: a real local HTTP server with browser sign-in and one MCP tool.
    provider = createServer(async (req, res) => {
      let body = "";
      for await (const chunk of req) body += chunk;
      const path = new URL(req.url!, origin).pathname;
      const json = (value: unknown, status = 200) => {
        res.writeHead(status, { "content-type": "application/json" });
        res.end(JSON.stringify(value));
      };
      if (path.startsWith("/.well-known/oauth-protected-resource")) return json({ resource: `${origin}/mcp`, authorization_servers: [origin] });
      if (path === "/.well-known/oauth-authorization-server") return json({
        issuer: origin, authorization_endpoint: `${origin}/authorize`, token_endpoint: `${origin}/token`, registration_endpoint: `${origin}/register`,
        code_challenge_methods_supported: ["S256"], token_endpoint_auth_methods_supported: ["none"], grant_types_supported: ["authorization_code"],
      });
      if (path === "/register") return json({ ...JSON.parse(body), client_id: "fixture-client" });
      if (path === "/token") return json({ access_token: "fixture-access", expires_in: 3600, token_type: "Bearer" });
      if (path === "/mcp") {
        if (req.headers.authorization !== "Bearer fixture-access") {
          res.setHeader("www-authenticate", `Bearer resource_metadata="${origin}/.well-known/oauth-protected-resource/mcp"`);
          return json({}, 401);
        }
        const rpc = JSON.parse(body);
        if (rpc.method === "notifications/initialized") return void res.writeHead(202).end();
        return json({ jsonrpc: "2.0", id: rpc.id, result: rpc.method === "initialize"
          ? { protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "fixture", version: "1" } }
          : { tools: [{ name: "list_meetings", description: "Lists meetings", inputSchema: { type: "object", properties: {} }, annotations: { readOnlyHint: true } }] } });
      }
      json({}, 404);
    });
    await new Promise<void>((resolve) => provider.listen(0, "127.0.0.1", resolve));
    origin = `http://127.0.0.1:${(provider.address() as AddressInfo).port}`;
  }, 120_000);

  afterAll(async () => {
    provider?.closeAllConnections();
    await new Promise<void>((resolve) => (provider ? provider.close(() => resolve()) : resolve()));
    await fixture?.cleanup();
    vi.unstubAllEnvs();
    if (keyDir) await rm(keyDir, { recursive: true, force: true });
  });

  async function person(options: { primaryAgent: boolean; member?: boolean }) {
    const userId = `person-${randomUUID()}`;
    const [company] = await db.insert(companies).values({ name: "Own sign-in fixture", issuePrefix: `S${randomUUID().slice(0, 5)}` }).returning();
    await db.insert(authUsers).values({ id: userId, name: "Person", email: `${userId}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId: company!.id, principalType: "user", principalId: userId, status: "active", membershipRole: options.member ? "member" : "admin" });
    const [own, other] = await db.insert(agents).values(["Own agent", "Other agent"].map((name) => ({
      companyId: company!.id, name, role: "engineer", adapterType: "process", adapterConfig: {}, runtimeConfig: {},
    }))).returning();
    if (options.primaryAgent) await db.insert(userCompanyPreferences).values({ companyId: company!.id, userId, primaryAgentId: own!.id, primaryAgentInitialized: true });
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = options.member
        ? { type: "board", userId, source: "session", isInstanceAdmin: false, companyIds: [company!.id], memberships: [{ companyId: company!.id, membershipRole: "member", status: "active" }] }
        : { type: "board", userId, source: "local_implicit", isInstanceAdmin: true };
      next();
    });
    app.use("/api", toolAccessRoutes(db, { deploymentMode: "local_trusted", deploymentExposure: "private", paperclipCloudConnector: null }));
    app.use(errorHandler);
    return { app, companyId: company!.id, own: own!.id, other: other!.id };
  }

  /** Connect and come back from the provider, without ever sending which agents may use it. */
  async function signIn(p: Awaited<ReturnType<typeof person>>, grantKind: "user" | "organization") {
    const connected = await request(p.app).post(`/api/companies/${p.companyId}/tools/apps/connect`)
      .send({ link: `${origin}/mcp`, name: "Meetings", grantKind }).expect(201);
    const state = new URL(connected.body.auth.startUrl).searchParams.get("state")!;
    const completed = await request(p.app).get("/api/tools/oauth/callback").query({ state, code: "fixture-code", iss: origin }).expect(200);
    return { connectionId: connected.body.connectionId as string, suggested: [connected.body.suggestedDefaults.access, completed.body.suggestedDefaults.access] };
  }

  const finalize = (p: Awaited<ReturnType<typeof person>>, connectionId: string) => request(p.app)
    .post(`/api/companies/${p.companyId}/tools/apps/${connectionId}/finalize-oauth-access`).send({ grantKind: "user" }).expect(200);

  /** Both halves of an agent's access: where the app is installed, and whom its access profile names. */
  async function reach(connectionId: string) {
    const installs = await db.select({ type: toolConnectionInstalls.targetType, id: toolConnectionInstalls.targetId })
      .from(toolConnectionInstalls).where(eq(toolConnectionInstalls.connectionId, connectionId));
    const bindings = await db.select({ type: toolProfileBindings.targetType, id: toolProfileBindings.targetId }).from(toolProfileBindings)
      .innerJoin(toolProfiles, eq(toolProfiles.id, toolProfileBindings.profileId))
      .where(and(eq(toolProfiles.profileKey, `app:${connectionId}`), eq(toolProfiles.status, "active")));
    return { installs, bindings };
  }

  it("a person's own sign-in goes to that person's primary agent only", async () => {
    const p = await person({ primaryAgent: true });
    const { connectionId, suggested } = await signIn(p, "user");
    const own = [{ type: "agent", id: p.own }];
    expect(await reach(connectionId)).toEqual({ installs: own, bindings: own });
    expect(suggested).toEqual([{ agentIds: [p.own] }, { agentIds: [p.own] }]);

    await finalize(p, connectionId);
    expect(await reach(connectionId)).toEqual({ installs: own, bindings: own });
  });

  it("a person without a primary agent opens it to nobody", async () => {
    const p = await person({ primaryAgent: false });
    const { connectionId, suggested } = await signIn(p, "user");
    expect(await reach(connectionId)).toEqual({ installs: [], bindings: [] });
    expect(suggested).toEqual([{ agentIds: [] }, { agentIds: [] }]);

    await finalize(p, connectionId);
    expect(await reach(connectionId)).toEqual({ installs: [], bindings: [] });
  });

  it("an existing choice stays as it is, the wide one included", async () => {
    for (const choice of ["company", "agent"] as const) {
      const p = await person({ primaryAgent: true });
      const { connectionId } = await signIn(p, "user");
      const target = { type: choice, id: choice === "company" ? p.companyId : p.other };
      await db.delete(toolConnectionInstalls).where(eq(toolConnectionInstalls.connectionId, connectionId));
      await db.insert(toolConnectionInstalls).values({ companyId: p.companyId, connectionId, targetType: target.type, targetId: target.id });
      await finalize(p, connectionId);
      expect(await reach(connectionId)).toEqual({ installs: [target], bindings: [target] });
    }
  });

  it("a saved choice of no agents stays as it is", async () => {
    const p = await person({ primaryAgent: true });
    const { connectionId } = await signIn(p, "user");
    await request(p.app).put(`/api/tool-connections/${connectionId}/installs`).send({ installs: [] }).expect(200);
    await finalize(p, connectionId);
    expect(await reach(connectionId)).toEqual({ installs: [], bindings: [] });
  });

  it("an ordinary member's own sign-in goes to that member's primary agent only", async () => {
    const p = await person({ primaryAgent: true, member: true });
    const { connectionId } = await signIn(p, "user");
    const own = [{ type: "agent", id: p.own }];
    expect(await reach(connectionId)).toEqual({ installs: own, bindings: own });
    // What a member may not do: open it to every agent.
    await request(p.app).put(`/api/tool-connections/${connectionId}/installs`).send({ installs: [{ targetType: "company", targetId: p.companyId }] }).expect(403);
    expect(await reach(connectionId)).toEqual({ installs: own, bindings: own });
  });

  it("control: a sign-in shared with the organization still starts with every agent", async () => {
    const p = await person({ primaryAgent: true });
    const { connectionId, suggested } = await signIn(p, "organization");
    const everyone = [{ type: "company", id: p.companyId }];
    expect(await reach(connectionId)).toEqual({ installs: everyone, bindings: everyone });
    expect(suggested).toEqual(["all_agents", "all_agents"]);
  });
});
