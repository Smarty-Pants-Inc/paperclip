import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, issues, issueThreadInteractions, toolCatalogEntries, toolConnectionInstalls, toolProfileBindings, toolProfiles, userCompanyPreferences } from "@paperclipai/db";
import { and, eq } from "drizzle-orm";
import { toolAccessRoutes } from "../routes/tool-access.js";
import { errorHandler } from "../middleware/index.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { toolAccessPolicyService } from "../services/tool-access-policy.js";
import { toolAccessService } from "../services/tool-access.js";
import { cloudBrokerFixture } from "./helpers/cloud-broker-fixture.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// Who may use a connection when the page (or an API caller) sends no choice of agents. A person's own sign-in used to be
// opened to every agent in the organization; it now starts with that person's primary agent, or with nobody.
describe("the server's own default for who may use a new sign-in (fork)", () => {
  let fixture: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let keyDir: string;
  let provider: Server;
  let origin: string;
  let discoveryUnavailable = false;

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
        if (discoveryUnavailable) return json({ error: "temporarily unavailable" }, 503);
        const rpc = JSON.parse(body);
        if (rpc.method === "notifications/initialized") return void res.writeHead(202).end();
        return json({ jsonrpc: "2.0", id: rpc.id, result: rpc.method === "initialize"
          ? { protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "fixture", version: "1" } }
          : { tools: [{ name: "list_meetings", description: "Lists meetings", inputSchema: { type: "object", properties: {} }, annotations: { readOnlyHint: true } },
            { name: "share_notes", description: "Shares notes", inputSchema: { type: "object", properties: {} }, annotations: { readOnlyHint: false } }] } });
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
    return { app, userId, companyId: company!.id, own: own!.id, other: other!.id };
  }

  /** Connect and come back from the provider, without ever sending which agents may use it. */
  async function signIn(p: Awaited<ReturnType<typeof person>>, grantKind: "user" | "organization", options: { reconnectConnectionId?: string; beforeCallback?: (connectionId: string) => Promise<unknown> } = {}) {
    const connected = await request(p.app).post(`/api/companies/${p.companyId}/tools/apps/connect`)
      .send({ link: `${origin}/mcp`, name: "Meetings", grantKind, ...(options.reconnectConnectionId ? { reconnectConnectionId: options.reconnectConnectionId } : {}) }).expect(201);
    const connectionId = connected.body.connectionId as string;
    await options.beforeCallback?.(connectionId);
    // An app whose sign-in still works is added again without a new one.
    if (!connected.body.auth) return { connectionId, catalog: connected.body.catalog as Array<{ id: string; toolName: string }>, suggested: [connected.body.suggestedDefaults.access] };
    const state = new URL(connected.body.auth.startUrl).searchParams.get("state")!;
    const completed = await request(p.app).get("/api/tools/oauth/callback").query({ state, code: "fixture-code", iss: origin }).expect(200);
    return { connectionId, catalog: completed.body.catalog as Array<{ id: string; toolName: string }>, suggested: [connected.body.suggestedDefaults.access, completed.body.suggestedDefaults.access] };
  }

  const finalize = (p: Awaited<ReturnType<typeof person>>, connectionId: string, status = 200) => request(p.app)
    .post(`/api/companies/${p.companyId}/tools/apps/${connectionId}/finalize-oauth-access`).send({ grantKind: "user" }).expect(status);
  const putInstalls = (p: Awaited<ReturnType<typeof person>>, connectionId: string, installs: Array<{ targetType: string; targetId: string }>, status = 200) =>
    request(p.app).put(`/api/tool-connections/${connectionId}/installs`).send({ installs }).expect(status);

  /** What a run of this agent may do with each action. */
  async function decisions(p: Awaited<ReturnType<typeof person>>, connectionId: string, agentId: string) {
    const catalog = await db.select().from(toolCatalogEntries).where(eq(toolCatalogEntries.connectionId, connectionId));
    return Object.fromEntries(await Promise.all(catalog.map(async (entry) => [entry.toolName, (await toolAccessPolicyService(db).decide({
      companyId: p.companyId, actor: { actorType: "agent", actorId: agentId, agentId },
      request: { connectionId, catalogEntryId: entry.id, toolName: entry.toolName, arguments: {} },
    })).decision])));
  }

  /** Both halves of an agent's access: where the app is installed, and whom its access profile names. */
  async function reach(connectionId: string) {
    const installs = await db.select({ type: toolConnectionInstalls.targetType, id: toolConnectionInstalls.targetId })
      .from(toolConnectionInstalls).where(eq(toolConnectionInstalls.connectionId, connectionId));
    const bindings = await db.select({ type: toolProfileBindings.targetType, id: toolProfileBindings.targetId }).from(toolProfileBindings)
      .innerJoin(toolProfiles, eq(toolProfiles.id, toolProfileBindings.profileId))
      .where(and(eq(toolProfiles.profileKey, `app:${connectionId}`), eq(toolProfiles.status, "active")));
    return { installs, bindings };
  }

  type Person = Awaited<ReturnType<typeof person>>;
  const connectPersonal = (p: Person) => request(p.app).post(`/api/companies/${p.companyId}/tools/apps/connect`)
    .send({ link: `${origin}/mcp`, name: "Meetings", grantKind: "user" }).expect(201);

  async function authorizeAgain(p: Person, id: string, interactionId?: string) {
    const started = await request(p.app).post(`/api/tools/oauth/${id}/start`)
      .send({ asCurrentUser: true, interactionId }).expect(200);
    const state = new URL(started.body.authorizationUrl).searchParams.get("state");
    const callback = request(p.app).get("/api/tools/oauth/callback").query({ state, code: "fixture-code", iss: origin });
    if (interactionId) callback.set("accept", "text/html").set("sec-fetch-site", "same-origin").set("sec-fetch-mode", "navigate");
    return callback.expect(200);
  }

  async function duringOutage<T>(run: () => PromiseLike<T>) {
    discoveryUnavailable = true;
    try { return await run(); } finally { discoveryUnavailable = false; }
  }

  async function failedSetup(p: Person) {
    const { body } = await connectPersonal(p);
    const state = new URL(body.auth.startUrl).searchParams.get("state");
    const result = await duringOutage(() => request(p.app).get("/api/tools/oauth/callback").query({ state, code: "fixture-code", iss: origin }));
    expect(result.status).toBe(502);
    expect(await reach(body.connectionId)).toEqual({ installs: [], bindings: [] });
    return body.connectionId as string;
  }

  const denied = { list_meetings: "deny", share_notes: "deny" };
  const allowed = { list_meetings: "allow", share_notes: "allow" };

  it("refresh after failed discovery lists actions but grants no access on its own", async () => {
    const p = await person({ primaryAgent: true });
    const id = await failedSetup(p);
    const result = await request(p.app).post(`/api/tool-connections/${id}/catalog/refresh`).send({}).expect(200);
    expect(result.body.catalog).toHaveLength(2);
    expect(await reach(id)).toEqual({ installs: [], bindings: [] });
    expect(await decisions(p, id, p.other)).toEqual(denied);
    await authorizeAgain(p, id);
    expect(await decisions(p, id, p.own)).toEqual(allowed);
    expect(await decisions(p, id, p.other)).toEqual(denied);
  });

  it.each([true, false])("retry after failed discovery grants only the primary agent if present (%s)", async (primaryAgent) => {
    const p = await person({ primaryAgent });
    const id = await failedSetup(p);
    const result = await authorizeAgain(p, id);
    const targets = primaryAgent ? [{ type: "agent", id: p.own }] : [];
    expect(await reach(id)).toEqual({ installs: targets, bindings: targets });
    expect(result.body.suggestedDefaults.access).toEqual({ agentIds: primaryAgent ? [p.own] : [] });
    expect(await decisions(p, id, p.own)).toEqual(primaryAgent ? allowed : denied);
    expect(await decisions(p, id, p.other)).toEqual(denied);
  });

  it.each([false, true])("only the requesting agent gets a task sign-in (failed discovery first: %s)", async (failFirst) => {
    const p = await person({ primaryAgent: true });
    const { body } = await connectPersonal(p);
    const id = body.connectionId as string;
    const [issue] = await db.insert(issues).values({
      companyId: p.companyId, title: "Read the notes", status: "in_progress", assigneeAgentId: p.other,
    }).returning();
    const [card] = await db.insert(issueThreadInteractions).values({
      companyId: p.companyId, issueId: issue!.id, kind: "connection_intent", status: "pending",
      addresseeUserId: p.userId, createdByAgentId: p.other,
      payload: {
        version: 1, serviceSlug: `connection:${id}`, serviceName: "Meetings",
        requestingAgentId: p.other, requestingAgentName: "Other agent", phase: "requested",
        setupAccess: { connectionId: id, access: { agentIds: [p.other] } },
      },
    }).returning();
    const readCard = async () => (await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, card!.id)))[0];
    if (failFirst) {
      await duringOutage(() => authorizeAgain(p, id, card!.id));
      expect(await readCard()).toMatchObject({ status: "pending", payload: { phase: "needs_retry" } });
      expect(await reach(id)).toEqual({ installs: [], bindings: [] });
    }
    await authorizeAgain(p, id, card!.id);
    expect(await readCard()).toMatchObject({ status: "accepted" });
    const requested = [{ type: "agent", id: p.other }];
    expect(await reach(id)).toEqual({ installs: requested, bindings: requested });
    expect(await decisions(p, id, p.own)).toEqual(denied);
    expect(await decisions(p, id, p.other)).toEqual(allowed);
  });

  it("a second sign-in reports the saved empty choice", async () => {
    const p = await person({ primaryAgent: true });
    const { connectionId } = await signIn(p, "user", { beforeCallback: (id) => putInstalls(p, id, []) });
    const result = await authorizeAgain(p, connectionId);
    expect(result.body.suggestedDefaults.access).toEqual({ agentIds: [] });
    expect(await reach(connectionId)).toEqual({ installs: [], bindings: [] });
  });

  it("deleting a profile after saving no agents prevents finalization from recreating it", async () => {
    const p = await person({ primaryAgent: true });
    const { connectionId } = await signIn(p, "user");
    await putInstalls(p, connectionId, []);
    const profiles = () => db.select().from(toolProfiles).where(eq(toolProfiles.profileKey, `app:${connectionId}`));
    const [profile] = await profiles();
    await request(p.app).delete(`/api/tool-profiles/${profile!.id}`).send({}).expect(200);
    await finalize(p, connectionId, 409);
    await request(p.app).post(`/api/tool-connections/${connectionId}/catalog/refresh`).send({}).expect(200);
    expect(await profiles()).toHaveLength(0);
    expect(await decisions(p, connectionId, p.own)).toEqual(denied);
  });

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

  it.each(["every agent", "another agent", "no agents"] as const)("a saved choice of %s stays exactly as it is, actions included", async (choice) => {
    const p = await person({ primaryAgent: true });
    const { connectionId, catalog } = await signIn(p, "user");
    const agentIds = choice === "another agent" ? [p.other] : [];
    // What the page saves: reading allowed, sharing only after a question.
    await request(p.app).post(`/api/companies/${p.companyId}/tools/apps/${connectionId}/finish`).send({
      enabledCatalogEntryIds: catalog.map((entry) => entry.id), askFirstCatalogEntryIds: catalog.filter((entry) => entry.toolName === "share_notes").map((entry) => entry.id),
      access: choice === "every agent" ? "all_agents" : { agentIds },
    }).expect(200);
    await putInstalls(p, connectionId, choice === "every agent" ? [{ targetType: "company", targetId: p.companyId }] : agentIds.map((targetId) => ({ targetType: "agent", targetId })));
    const before = [await reach(connectionId), await decisions(p, connectionId, p.own), await decisions(p, connectionId, p.other)];
    expect(before[2]).toEqual(choice === "no agents" ? { list_meetings: "deny", share_notes: "deny" } : { list_meetings: "allow", share_notes: "require_approval" });

    const finished = await finalize(p, connectionId);
    expect(finished.body.policies).toHaveLength(1);
    expect([await reach(connectionId), await decisions(p, connectionId, p.own), await decisions(p, connectionId, p.other)]).toEqual(before);
  });

  it("\"no agents\", saved before the sign-in comes back, is what the sign-in gets and what it answers", async () => {
    const p = await person({ primaryAgent: true });
    const { connectionId, suggested } = await signIn(p, "user", { beforeCallback: (id) => putInstalls(p, id, []) });
    expect(suggested[1]).toEqual({ agentIds: [] });
    expect(await reach(connectionId)).toEqual({ installs: [], bindings: [] });
  });

  it.each(["archived", "deleted"] as const)("access that a person took away (%s) is refused here and stays off", async (kind) => {
    const p = await person({ primaryAgent: true });
    const { connectionId } = await signIn(p, "user");
    expect(await decisions(p, connectionId, p.own)).toEqual({ list_meetings: "allow", share_notes: "allow" });
    const [profile] = await db.select().from(toolProfiles).where(eq(toolProfiles.profileKey, `app:${connectionId}`));
    if (kind === "archived") await request(p.app).patch(`/api/tool-profiles/${profile!.id}`).send({ status: "archived" }).expect(200);
    else await request(p.app).delete(`/api/tool-profiles/${profile!.id}`).send({}).expect(200);
    const off = { list_meetings: "deny", share_notes: "deny" };
    expect(await decisions(p, connectionId, p.own)).toEqual(off);

    await finalize(p, connectionId, 409);
    expect(await decisions(p, connectionId, p.own)).toEqual(off);
    expect((await reach(connectionId)).bindings).toEqual([]);
  });

  it("an own app that is added again keeps \"no agents\"", async () => {
    const p = await person({ primaryAgent: true });
    const { connectionId } = await signIn(p, "user", { beforeCallback: (id) => putInstalls(p, id, []) });
    const [profile] = await db.select().from(toolProfiles).where(eq(toolProfiles.profileKey, `app:${connectionId}`));
    await request(p.app).patch(`/api/tool-profiles/${profile!.id}`).send({ status: "archived" }).expect(200);
    const again = await signIn(p, "user", { reconnectConnectionId: connectionId });
    expect(again.connectionId).toBe(connectionId);
    expect(again.suggested).toEqual([{ agentIds: [] }]);
    expect(await reach(connectionId)).toEqual({ installs: [], bindings: [] });
  });

  function remoteCatalog(toolName: string) {
    return {
      remoteHttpEndpointLookup: async () => [{ address: "8.8.8.8", family: 4 as const }],
      remoteHttpRequest: async (_url: string, init: RequestInit) => {
        if (discoveryUnavailable) return new Response(null, { status: 503 });
        const rpc = JSON.parse(String(init.body));
        if (rpc.method === "notifications/initialized") return new Response(null, { status: 202 });
        return Response.json({ jsonrpc: "2.0", id: rpc.id, result: rpc.method === "initialize" ? { protocolVersion: "2025-06-18" }
          : { tools: [{ name: toolName, inputSchema: { type: "object", properties: {} }, annotations: { readOnlyHint: true } }] } });
      },
    };
  }

  it("Vercel retry finishes personal setup and later reports a saved empty choice", async () => {
    const p = await person({ primaryAgent: true });
    const actor = { actorType: "user" as const, actorId: p.userId, sessionId: randomUUID() };
    vi.stubEnv("PAPERCLIP_VERCEL_CONNECT_ENABLED", "true");
    vi.stubEnv("PAPERCLIP_VERCEL_CONNECT_ACCESS_TOKEN", "fixture-bootstrap");
    try {
      const connector = { id: "scl_notion", uid: "notion-paperclip", type: "oauth" as const };
      let state = "";
      const service = toolAccessService(db, {
        vercelConnectClient: {
          getConnectorMetadata: async () => ({
            ...connector, name: "Notion", service: "notion", createdAt: Date.now(), updatedAt: Date.now(), vendor: {},
          }),
          getToken: async () => ({ token: "fixture-access", tokenId: "stk_notion", connector, expiresAt: Date.now() + 60_000 }),
          startAuthorization: async (_input, url) => {
            state = new URL(url).searchParams.get("state")!;
            return { request: randomUUID(), verifier: "fixture", url: "https://vercel.com/connect/authorize/fixture", expiresAt: Date.now() + 60_000 };
          },
          revoke: async () => {}, evict: () => {},
        },
        ...remoteCatalog("search_pages"),
      });
      const { connectionId } = await service.connectGalleryApp(p.companyId, {
        galleryKey: "notion", credentialSource: "vercel_connect", vercelConnect: { connector: connector.uid }, grantKind: "user",
      }, actor);
      const authorize = async () => {
        await service.startOAuth(p.companyId, connectionId, { redirectUri: "http://127.0.0.1:3100/api/tools/oauth/callback", actor });
        return service.completeVercelConnectCallback({ state, actor });
      };
      await expect(duringOutage(authorize)).rejects.toMatchObject({ status: 502 });
      expect(await reach(connectionId)).toEqual({ installs: [], bindings: [] });
      const completed = await authorize();
      const own = [{ type: "agent", id: p.own }];
      expect(await reach(connectionId)).toEqual({ installs: own, bindings: own });
      expect(completed.suggestedDefaults.access).toEqual({ agentIds: [p.own] });
      await service.putConnectionInstalls(connectionId, { installs: [] }, actor);
      expect((await authorize()).suggestedDefaults.access).toEqual({ agentIds: [] });
      expect(await reach(connectionId)).toEqual({ installs: [], bindings: [] });
    } finally {
      vi.stubEnv("PAPERCLIP_VERCEL_CONNECT_ENABLED", "");
      vi.stubEnv("PAPERCLIP_VERCEL_CONNECT_ACCESS_TOKEN", "");
    }
  });

  it("Workspace reauthorization keeps nobody selected and switching Workspace off refuses finalization", async () => {
    const p = await person({ primaryAgent: true });
    const actor = { actorType: "user" as const, actorId: p.userId };
    const settings = instanceSettingsService(db);
    const before = await settings.getExperimental();
    await settings.updateExperimental({ enableGoogleWorkspaceConnector: true });
    vi.stubEnv("PAPERCLIP_CLOUD_TENANT_SERVER_TOKEN", "fixture-tenant-token");
    try {
      const service = toolAccessService(db, {
        paperclipCloudConnector: cloudBrokerFixture({ profiles: ["workspace.all"] }).connector(),
        ...remoteCatalog("get_message"),
      });
      const { connectionId } = await service.connectGalleryApp(p.companyId, {
        galleryKey: "google-workspace", connectionMethodKey: "paperclip-workspace", grantKind: "user",
      }, actor);
      await service.putConnectionInstalls(connectionId, { installs: [] }, actor);
      for (const claimId of ["initial", "again"]) {
        const started = await service.startOAuth(p.companyId, connectionId, {
          redirectUri: "https://paperclip.example/api/tools/oauth/cloud-connector/callback", actor, workspaceServices: { gmail: "read" },
        });
        const state = new URL(started.authorizationUrl).searchParams.get("state")!;
        const completed = await service.completePaperclipCloudConnectorCallback({ state, claimId, actor });
        expect.soft(completed.suggestedDefaults.access).toEqual({ agentIds: [] });
        expect(await reach(connectionId)).toEqual({ installs: [], bindings: [] });
      }
      await finalize(p, connectionId);
      await settings.updateExperimental({ enableGoogleWorkspaceConnector: false });
      await finalize(p, connectionId, 403);
    } finally {
      await settings.updateExperimental({ enableGoogleWorkspaceConnector: before.enableGoogleWorkspaceConnector });
      vi.stubEnv("PAPERCLIP_CLOUD_TENANT_SERVER_TOKEN", "");
    }
  });

  it("Gmail through the managed sign-in goes to the person's primary agent only, also when it was removed and is added again", async () => {
    const p = await person({ primaryAgent: true });
    await instanceSettingsService(db).updateExperimental({ enableGoogleWorkspaceConnector: true });
    // The real connector client against the boundary fixture of the cloud broker.
    const service = toolAccessService(db, {
      paperclipCloudConnector: cloudBrokerFixture().connector(),
      ...remoteCatalog("get_message"),
    });
    const actor = { actorType: "user" as const, actorId: p.userId };
    vi.stubEnv("PAPERCLIP_CLOUD_TENANT_SERVER_TOKEN", "fixture-tenant-token");
    try {
      const own = [{ type: "agent", id: p.own }];
      let connectionId: string | undefined;
      for (const claimId of ["first-setup", "added-again"]) {
        const connected = await service.connectGalleryApp(p.companyId, { galleryKey: "gmail", connectionMethodKey: "paperclip-draft", grantKind: "user", name: "Gmail",
          ...(connectionId ? { reconnectConnectionId: connectionId } : {}) }, actor);
        connectionId = connected.connectionId;
        const started = await service.startOAuth(p.companyId, connectionId, { redirectUri: "https://paperclip.example/api/tools/oauth/cloud-connector/callback", actor });
        const completed = await service.completePaperclipCloudConnectorCallback({ state: new URL(started.authorizationUrl).searchParams.get("state")!, claimId, actor });
        expect(await reach(connectionId)).toEqual({ installs: own, bindings: own });
        expect(completed.suggestedDefaults.access).toEqual({ agentIds: [p.own] });
        if (claimId === "first-setup") await service.archiveConnection(connectionId, p.companyId, actor);
      }
    } finally { vi.stubEnv("PAPERCLIP_CLOUD_TENANT_SERVER_TOKEN", ""); }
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
