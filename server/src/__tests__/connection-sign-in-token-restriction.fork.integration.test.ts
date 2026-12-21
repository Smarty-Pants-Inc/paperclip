import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import express from "express";
import { and, eq, inArray } from "drizzle-orm";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  companies,
  companyMemberships,
  companySecrets,
  connectionGrants,
  createDb,
  heartbeatRuns,
  issues,
  projects,
  toolApplications,
  toolConnections,
  toolProfileBindings,
  toolProfiles,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { environmentRoutes } from "../routes/environments.js";
import { secretRoutes } from "../routes/secrets.js";
import { toolAccessRoutes } from "../routes/tool-access.js";
import { toolGatewayRoutes } from "../routes/tool-gateway.js";
import { createToolGatewayService } from "../services/tool-gateway.js";
import { backfillLegacyToolOAuthTokens } from "../services/tool-oauth-legacy-backfill.js";
import { secretService } from "../services/secrets.js";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";

// A connection's sign-in tokens are company secrets at `oauth.access_token`
// and `oauth.refresh_token`. Nothing but the connection may use them: they can
// be neither bound to an agent or an environment nor read without a binding.
// These cases complete a real sign-in through the connect, OAuth callback and
// finish routes against a local sign-in service, then drive each write that
// can take a token's refs away (an edit of either credential list, a header
// rename, a reconnect, Remove) and check, through the environment routes, that
// each token can still be neither bound nor read by a draft probe. Section 7
// then runs Remove after each such path and counts what the vault keeps. An
// older sign-in's tokens are written the way an older release left them: no
// mark on the refs and no system purpose on the secrets.

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

type Db = ReturnType<typeof createDb>;

const BOARD_USER = "board-user";
const SIGNING_SECRET = "connection-sign-in-token-restriction-test";
const TOKEN_PATHS = ["oauth.access_token", "oauth.refresh_token"] as const;
const RESTRICTED = { bind: 403, read: 403 };

function synthetic() {
  return `synthetic-${randomUUID()}`;
}

function boardApp(router: express.Router) {
  const app = express();
  app.use(express.json());
  app.use((req, _res, next) => {
    req.actor = {
      type: "board",
      userId: BOARD_USER,
      userName: "Board User",
      userEmail: null,
      isInstanceAdmin: true,
      source: "local_implicit",
    };
    next();
  });
  app.use("/api", router);
  app.use(errorHandler);
  return app;
}

// A local sign-in service with dynamic client registration and a public
// client, whose MCP endpoint answers only the access token it issued.
async function startSignInService() {
  const accessToken = synthetic();
  const refreshToken = synthetic();
  let toolCalls = 0;
  let origin = "";
  const server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk) => chunks.push(Buffer.from(chunk)));
    req.on("end", () => {
      const body = Buffer.concat(chunks).toString("utf8");
      const path = new URL(req.url ?? "/", origin).pathname;
      const json = (value: unknown, status = 200) => {
        res.writeHead(status, { "content-type": "application/json" });
        res.end(JSON.stringify(value));
      };
      if (path.startsWith("/.well-known/oauth-protected-resource")) {
        json({ resource: `${origin}/mcp`, authorization_servers: [origin] });
        return;
      }
      if (path === "/.well-known/oauth-authorization-server") {
        json({
          issuer: origin, authorization_endpoint: `${origin}/authorize`, token_endpoint: `${origin}/token`,
          registration_endpoint: `${origin}/register`, code_challenge_methods_supported: ["S256"],
          token_endpoint_auth_methods_supported: ["none"], scopes_supported: ["tools.read", "offline_access"],
          grant_types_supported: ["authorization_code", "refresh_token"],
        });
        return;
      }
      if (path === "/register") {
        json({ ...JSON.parse(body), client_id: "synthetic-client" });
        return;
      }
      if (path === "/token") {
        json({ access_token: accessToken, refresh_token: refreshToken, expires_in: 3600, token_type: "Bearer", scope: "tools.read offline_access" });
        return;
      }
      if (path === "/mcp") {
        if (req.headers.authorization !== `Bearer ${accessToken}`) {
          res.setHeader("www-authenticate", `Bearer resource_metadata="${origin}/.well-known/oauth-protected-resource/mcp"`);
          json({}, 401);
          return;
        }
        const rpc = JSON.parse(body || "{}") as { id?: unknown; method?: string };
        if (rpc.id === undefined) {
          res.writeHead(202).end();
          return;
        }
        if (rpc.method === "initialize") {
          json({ jsonrpc: "2.0", id: rpc.id, result: {
            protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "synthetic-sign-in", version: "0.0.0" },
          } });
          return;
        }
        if (rpc.method === "tools/list") {
          json({ jsonrpc: "2.0", id: rpc.id, result: { tools: [{
            name: "kv_set", description: "Set a value",
            inputSchema: {
              type: "object", properties: { key: { type: "string" }, value: { type: "string" } },
              required: ["key", "value"], additionalProperties: false,
            },
            annotations: { readOnlyHint: true },
          }] } });
          return;
        }
        toolCalls += 1;
        json({ jsonrpc: "2.0", id: rpc.id, result: { content: [{ type: "text", text: "recorded" }], structuredContent: { recorded: true } } });
        return;
      }
      json({}, 404);
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Expected a TCP address for the sign-in service");
  origin = `http://127.0.0.1:${address.port}`;
  return {
    origin,
    toolCalls: () => toolCalls,
    close: () => new Promise<void>((resolve, reject) => {
      server.closeAllConnections();
      server.close((error) => (error ? reject(error) : resolve()));
    }),
  };
}

type SignInService = Awaited<ReturnType<typeof startSignInService>>;

// A local port nothing listens on, so an SSH probe fails at once.
async function closedPort() {
  const server = createServer();
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Expected a TCP address");
  await new Promise<void>((resolve, reject) => server.close((error) => (error ? reject(error) : resolve())));
  return address.port;
}

function sshConfig(port: number, privateKeySecretId: string) {
  return {
    host: "127.0.0.1", port, username: "synthetic", remoteWorkspacePath: "/synthetic", strictHostKeyChecking: false,
    privateKeySecretRef: { type: "secret_ref", secretId: privateKeySecretId, version: "latest" },
  };
}

describeEmbeddedPostgres("a connection's sign-in tokens stay restricted whatever write takes their refs away", () => {
  let db!: Db;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-sign-in-token-restriction-");
    db = createDb(tempDb.connectionString);
  }, 90_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await tempDb?.cleanup();
  });

  const toolAccessApp = () => boardApp(toolAccessRoutes(db));
  const secretsApp = () => boardApp(secretRoutes(db));
  const environmentsApp = () => boardApp(environmentRoutes(db));

  async function createCompany() {
    const [company] = await db.insert(companies).values({
      name: `Sign-in tokens ${randomUUID()}`,
      issuePrefix: `ST${randomUUID().slice(0, 6).toUpperCase()}`,
    }).returning();
    await db.insert(companyMemberships).values({
      companyId: company!.id, principalType: "user", principalId: BOARD_USER, status: "active", membershipRole: "admin",
    });
    return company!;
  }

  async function createSecretThroughRoute(companyId: string, value: string, key?: string) {
    const response = await request(secretsApp()).post(`/api/companies/${companyId}/secrets`).send({
      name: `Hand made key ${randomUUID()}`,
      key: key ?? `hand_made_key_${randomUUID().replace(/-/g, "")}`,
      provider: "local_encrypted",
      value,
    });
    expect(response.status, JSON.stringify(response.body?.error ?? null)).toBe(201);
    return response.body as { id: string };
  }

  async function connectionRow(connectionId: string) {
    const [row] = await db.select().from(toolConnections).where(eq(toolConnections.id, connectionId));
    return row!;
  }

  function patchConnection(connectionId: string, body: Record<string, unknown>) {
    return request(toolAccessApp()).patch(`/api/tool-connections/${connectionId}`).send(body);
  }

  async function readConnection(connectionId: string) {
    const read = await request(toolAccessApp()).get(`/api/tool-connections/${connectionId}`);
    expect(read.status).toBe(200);
    return read.body as { credentialRefs: Array<Record<string, unknown>>; credentialSecretRefs: Array<{ configPath: string; secretId: string }> };
  }

  async function removeThroughRoute(connectionId: string) {
    const removed = await request(toolAccessApp()).delete(`/api/tool-connections/${connectionId}`);
    expect(removed.status, JSON.stringify(removed.body?.error ?? null)).toBe(200);
    return removed.body as { removal: { secretsRevoked: number; secretsRetainedShared: number } };
  }

  // Binds a secret to a new SSH environment as its private key.
  function bindToEnvironment(companyId: string, port: number, secretId: string) {
    return request(environmentsApp()).post(`/api/companies/${companyId}/environments`)
      .send({ name: `Environment ${randomUUID()}`, driver: "ssh", config: sshConfig(port, secretId) });
  }

  // Reads a secret with no binding: a draft SSH probe resolves its private key directly.
  function readInDraftProbe(companyId: string, port: number, secretId: string) {
    return request(environmentsApp()).post(`/api/companies/${companyId}/environments/probe-config`)
      .send({ driver: "ssh", config: sshConfig(port, secretId) });
  }

  // What a person can do with each secret: bind it, and read it without a binding.
  async function uses(companyId: string, port: number, secretIds: Record<string, string>) {
    const result: Record<string, { bind: number; read: number }> = {};
    for (const [name, secretId] of Object.entries(secretIds)) {
      result[name] = {
        bind: (await bindToEnvironment(companyId, port, secretId)).status,
        read: (await readInDraftProbe(companyId, port, secretId)).status,
      };
    }
    return result;
  }

  // The secrets any connection or grant of the company names at a token path.
  async function namedAtTokenPaths(companyId: string) {
    const rows = [
      ...(await db.select({ refs: toolConnections.credentialSecretRefs }).from(toolConnections).where(eq(toolConnections.companyId, companyId))),
      ...(await db.select({ refs: connectionGrants.credentialSecretRefs }).from(connectionGrants).where(eq(connectionGrants.companyId, companyId))),
    ];
    return new Set(rows.flatMap((row) => row.refs)
      .filter((ref) => (TOKEN_PATHS as readonly string[]).includes(ref.configPath)).map((ref) => ref.secretId));
  }

  async function storedSecretIds(secretIds: string[]) {
    return (await db.select({ id: companySecrets.id }).from(companySecrets).where(inArray(companySecrets.id, secretIds)))
      .map((row) => row.id).sort();
  }

  // Whether the connection and each of its grants name the secret at the path
  // with the connection's mark.
  async function markedAt(connectionId: string, configPath: string, secretId: string) {
    const rows = [
      { refs: (await connectionRow(connectionId)).credentialSecretRefs },
      ...(await db.select({ refs: connectionGrants.credentialSecretRefs }).from(connectionGrants).where(eq(connectionGrants.connectionId, connectionId))),
    ];
    return rows.map((row) => row.refs.some((ref) => ref.configPath === configPath && ref.secretId === secretId && ref.madeByConnection === true));
  }

  // The refs and token secrets an older sign-in left: no mark on any ref of the
  // connection or its grants, and no system purpose on its token secrets.
  async function asAnOlderSignInLeftIt(connectionId: string, tokenIds: string[]) {
    const unmark = <T extends { madeByConnection?: true }>(refs: T[]) => refs.map(({ madeByConnection: _mark, ...ref }) => ref);
    const row = await connectionRow(connectionId);
    await db.update(toolConnections).set({ credentialSecretRefs: unmark(row.credentialSecretRefs) })
      .where(eq(toolConnections.id, connectionId));
    for (const grant of await db.select().from(connectionGrants).where(eq(connectionGrants.connectionId, connectionId))) {
      await db.update(connectionGrants).set({ credentialSecretRefs: unmark(grant.credentialSecretRefs) })
        .where(eq(connectionGrants.id, grant.id));
    }
    await db.update(companySecrets).set({ systemPurpose: null }).where(inArray(companySecrets.id, tokenIds));
  }

  type Made = "new" | "older";
  type Policy = "shared" | "per_user_with_fallback";

  // A completed sign-in through the routes, on a connection with the given
  // policy, as this release or an older one left it.
  async function signIn(policy: Policy, made: Made, service: SignInService, options: { finish?: boolean } = {}) {
    const company = await createCompany();
    const app = toolAccessApp();
    const connected = await request(app).post(`/api/companies/${company.id}/tools/apps/connect`)
      .send({ link: `${service.origin}/mcp`, name: `Signed in ${randomUUID()}`, grantKind: "organization" });
    expect(connected.status, JSON.stringify(connected.body?.error ?? null)).toBe(201);
    const connectionId = connected.body.connectionId as string;
    const state = new URL(connected.body.auth.startUrl).searchParams.get("state");
    expect(state).toBeTruthy();
    const completed = await request(app).get("/api/tools/oauth/callback")
      .query({ state, code: "synthetic-code", iss: service.origin });
    expect(completed.status, JSON.stringify(completed.body?.error ?? null)).toBe(200);
    if (options.finish !== false) {
      const finished = await request(app).post(`/api/companies/${company.id}/tools/apps/${connectionId}/finish`)
        .send({ enabledCatalogEntryIds: completed.body.catalog.map((entry: { id: string }) => entry.id), askFirstCatalogEntryIds: [], access: "all_agents" });
      expect(finished.status, JSON.stringify(finished.body?.error ?? null)).toBe(200);
    }
    if (policy !== "shared") {
      const switched = await patchConnection(connectionId, { credentialPolicy: policy });
      expect(switched.status, JSON.stringify(switched.body?.error ?? null)).toBe(200);
    }
    const refs = (await connectionRow(connectionId)).credentialSecretRefs;
    const tokens = Object.fromEntries(TOKEN_PATHS.map((path) => [path, refs.find((ref) => ref.configPath === path)!.secretId]));
    expect(Object.values(tokens).every(Boolean)).toBe(true);
    if (made === "older") await asAnOlderSignInLeftIt(connectionId, Object.values(tokens));
    return { companyId: company.id, connectionId, tokens, port: await closedPort() };
  }

  async function agentCall(companyId: string, connectionId: string) {
    const [agent] = await db.insert(agents).values({
      companyId, name: `Agent ${randomUUID()}`, role: "engineer", adapterType: "process",
      adapterConfig: {}, runtimeConfig: {}, permissions: {},
    }).returning();
    const [project] = await db.insert(projects).values({ companyId, name: `Project ${randomUUID()}` }).returning();
    const [issue] = await db.insert(issues).values({
      companyId, projectId: project!.id, title: `Sign-in token issue ${randomUUID()}`, status: "in_progress", assigneeAgentId: agent!.id,
    }).returning();
    const [run] = await db.insert(heartbeatRuns).values({
      companyId, agentId: agent!.id, invocationSource: "assignment", status: "running",
      contextSnapshot: { issueId: issue!.id, projectId: project!.id },
    }).returning();
    const [profile] = await db.insert(toolProfiles).values({
      companyId, profileKey: `gateway-all-${randomUUID()}`, name: `Gateway all profile ${randomUUID()}`, defaultAction: "allow",
    }).returning();
    await db.insert(toolProfileBindings).values({ companyId, profileId: profile!.id, targetType: "agent", targetId: agent!.id });
    const gateway = createToolGatewayService(db, { toolActionSigningSecret: SIGNING_SECRET });
    const session = await gateway.createSession({ companyId, agentId: agent!.id, runId: run!.id });
    const tool = (await gateway.listToolsForSession(session.token)).find((entry) => entry.connectionId === connectionId);
    expect(tool).toBeTruthy();
    const app = express();
    app.use(express.json());
    app.use("/api", toolGatewayRoutes(db, gateway));
    return request(app).post("/api/tool-gateway/tools/call")
      .set("x-paperclip-tool-gateway-token", session.token)
      .send({ tool: tool!.name, parameters: { key: "alpha", value: "one" } });
  }

  async function expectAgentCallReachesService(companyId: string, connectionId: string, service: SignInService) {
    const before = service.toolCalls();
    const response = await agentCall(companyId, connectionId);
    expect(response.status, JSON.stringify({ reasonCode: response.body?.reasonCode, error: response.body?.error })).toBe(200);
    expect(response.body).toMatchObject({ status: "completed" });
    expect(service.toolCalls()).toBe(before + 1);
  }

  const combinations = [
    ["shared", "new"], ["shared", "older"], ["per_user_with_fallback", "new"], ["per_user_with_fallback", "older"],
  ] as const satisfies ReadonlyArray<readonly [Policy, Made]>;

  describe("1: an edit whose credentialSecretRefs leave out the token paths", () => {
    it.each(combinations)("(%s, %s sign-in) a new sign-in's token refs stay; an older one's refresh token, taken off its path, can be neither bound nor read without a binding", async (policy, made) => {
      const service = await startSignInService();
      try {
        const { companyId, connectionId, tokens, port } = await signIn(policy, made, service);
        const read = await readConnection(connectionId);
        const patch = await patchConnection(connectionId, {
          credentialSecretRefs: read.credentialSecretRefs.filter((ref) => !(TOKEN_PATHS as readonly string[]).includes(ref.configPath)),
        });
        expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBe(200);
        // The edit keeps a ref the connection marked as its own sign-in's, so
        // a new sign-in's refresh token is still named at its path; an older
        // sign-in's unmarked ref goes, and the token is named there by nothing.
        expect((await namedAtTokenPaths(companyId)).has(tokens["oauth.refresh_token"]!)).toBe(made === "new");
        // The connection and its organization grant name each token at its path:
        // a new sign-in's with the mark, so Remove finds and deletes them.
        if (made === "new")
          for (const path of TOKEN_PATHS) expect(await markedAt(connectionId, path, tokens[path]!)).toEqual([true, true]);
        expect(await storedSecretIds(Object.values(tokens))).toEqual(Object.values(tokens).sort());
        expect(await uses(companyId, port, tokens)).toEqual({ "oauth.access_token": RESTRICTED, "oauth.refresh_token": RESTRICTED });
      } finally {
        await service.close();
      }
    });
  });

  describe("2: an edit that clears the headers, then Remove", () => {
    it.each(combinations)("(%s, %s sign-in) both tokens stay restricted after the edit; Remove then deletes a new sign-in's tokens and keeps an older one's restricted", async (policy, made) => {
      const service = await startSignInService();
      try {
        const { companyId, connectionId, tokens, port } = await signIn(policy, made, service);
        const patch = await patchConnection(connectionId, { credentialRefs: [] });
        expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBe(200);
        expect(await uses(companyId, port, tokens)).toEqual({ "oauth.access_token": RESTRICTED, "oauth.refresh_token": RESTRICTED });

        const removed = await removeThroughRoute(connectionId);
        if (made === "new") {
          expect(await storedSecretIds(Object.values(tokens))).toEqual([]);
          expect(removed.removal.secretsRevoked).toBe(2);
          expect(removed.removal.secretsRetainedShared).toBe(0);
        } else {
          expect(await storedSecretIds(Object.values(tokens))).toEqual(Object.values(tokens).sort());
          expect(removed.removal.secretsRevoked).toBe(0);
          expect(removed.removal.secretsRetainedShared).toBe(2);
          expect(await uses(companyId, port, tokens)).toEqual({ "oauth.access_token": RESTRICTED, "oauth.refresh_token": RESTRICTED });
        }
      } finally {
        await service.close();
      }
    });
  });

  describe("3: an edit that renames the sign-in's header", () => {
    it.each(["new", "older"] as const)("(shared, %s sign-in) the agent call still sends the access token, and neither token can be bound or read without a binding", async (made) => {
      const service = await startSignInService();
      try {
        const { companyId, connectionId, tokens, port } = await signIn("shared", made, service);
        const read = await readConnection(connectionId);
        const header = read.credentialRefs.find((ref) => ref.name === "oauth.access_token");
        expect(header).toBeTruthy();
        const patch = await patchConnection(connectionId, {
          credentialRefs: [...read.credentialRefs.filter((ref) => ref !== header), { ...header, name: "authorization" }],
        });
        expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBe(200);
        await expectAgentCallReachesService(companyId, connectionId, service);
        expect(await uses(companyId, port, tokens)).toEqual({ "oauth.access_token": RESTRICTED, "oauth.refresh_token": RESTRICTED });
      } finally {
        await service.close();
      }
    });
  });

  describe("4: a reconnect of the access token header", () => {
    it.each(["new", "older"] as const)("(shared, %s sign-in) the token it replaces and the one it writes can be neither bound nor read without a binding", async (made) => {
      const service = await startSignInService();
      try {
        const { companyId, connectionId, tokens, port } = await signIn("shared", made, service);
        const reconnected = await request(toolAccessApp()).post(`/api/tool-connections/${connectionId}/reconnect`)
          .send({ credentialValues: { "oauth.access_token": synthetic() } });
        expect(reconnected.status, JSON.stringify(reconnected.body?.details ?? reconnected.body?.error ?? null)).toBe(200);
        const written = (await connectionRow(connectionId)).credentialSecretRefs.find((ref) => ref.configPath === "oauth.access_token")!.secretId;
        const replaced: Record<string, string> = written === tokens["oauth.access_token"] ? {} : { replaced: tokens["oauth.access_token"]! };
        expect(await uses(companyId, port, { ...replaced, written, refresh: tokens["oauth.refresh_token"]! }))
          .toEqual({ ...(Object.keys(replaced).length ? { replaced: RESTRICTED } : {}), written: RESTRICTED, refresh: RESTRICTED });
      } finally {
        await service.close();
      }
    });
  });

  describe("5: the start-up backfill of tokens an older release kept in a connection's config", () => {
    it("(shared) after the backfill stores them as secrets, an edit that leaves out the token paths leaves neither token bindable or readable without a binding", async () => {
      const company = await createCompany();
      const port = await closedPort();
      const [application] = await db.insert(toolApplications).values({
        companyId: company.id, applicationKey: `older-oauth-${randomUUID()}`, name: `Older OAuth ${randomUUID()}`,
        type: "mcp_http", status: "active",
      }).returning();
      const oauth = { provider: "older", access_token: synthetic(), refresh_token: synthetic(), expiresAt: "2099-01-01T00:00:00.000Z" };
      const [connection] = await db.insert(toolConnections).values({
        companyId: company.id, applicationId: application!.id, name: `Older OAuth connection ${randomUUID()}`,
        uid: `test/${randomUUID()}`, transport: "mcp_remote", authKind: "oauth", status: "active", enabled: true,
        config: { url: "http://127.0.0.1:9/mcp", oauth }, transportConfig: { url: "http://127.0.0.1:9/mcp", oauth },
        credentialSecretRefs: [], credentialRefs: [],
      }).returning();
      await backfillLegacyToolOAuthTokens(db);

      const refs = (await connectionRow(connection!.id)).credentialSecretRefs;
      const tokens = Object.fromEntries(TOKEN_PATHS.map((path) => [path, refs.find((ref) => ref.configPath === path)!.secretId]));
      expect(await uses(company.id, port, tokens)).toEqual({ "oauth.access_token": RESTRICTED, "oauth.refresh_token": RESTRICTED });

      const patch = await patchConnection(connection!.id, {
        credentialSecretRefs: refs.filter((ref) => !(TOKEN_PATHS as readonly string[]).includes(ref.configPath)),
      });
      expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBe(200);
      expect((await namedAtTokenPaths(company.id)).has(tokens["oauth.refresh_token"]!)).toBe(false);
      expect(await uses(company.id, port, tokens)).toEqual({ "oauth.access_token": RESTRICTED, "oauth.refresh_token": RESTRICTED });
    });
  });

  describe("6: guards", () => {
    it("(guard) after a new sign-in the health check, the catalog refresh and the agent call all reach the service with the access token", async () => {
      const service = await startSignInService();
      try {
        const { companyId, connectionId } = await signIn("shared", "new", service);
        const health = await request(toolAccessApp()).post(`/api/tool-connections/${connectionId}/health-check`).send({});
        expect(health.status, JSON.stringify(health.body?.details ?? health.body?.error ?? null)).toBe(200);
        const refreshed = await request(toolAccessApp()).post(`/api/tool-connections/${connectionId}/catalog/refresh`);
        expect(refreshed.status, JSON.stringify(refreshed.body?.details ?? refreshed.body?.error ?? null)).toBe(200);
        await expectAgentCallReachesService(companyId, connectionId, service);
      } finally {
        await service.close();
      }
    });

    it("(guard) revoking the organization grant leaves an older sign-in's tokens restricted", async () => {
      const service = await startSignInService();
      try {
        const { companyId, connectionId, tokens, port } = await signIn("shared", "older", service);
        const [grant] = await db.select().from(connectionGrants).where(and(
          eq(connectionGrants.connectionId, connectionId), eq(connectionGrants.kind, "organization"), eq(connectionGrants.isDefault, true)));
        const revoked = await request(toolAccessApp()).delete(`/api/tool-connections/${connectionId}/grants/${grant!.id}`);
        expect(revoked.status, JSON.stringify(revoked.body?.error ?? null)).toBe(200);
        expect(await uses(companyId, port, tokens)).toEqual({ "oauth.access_token": RESTRICTED, "oauth.refresh_token": RESTRICTED });
      } finally {
        await service.close();
      }
    });

    it("(guard) a hand-made secret an environment holds, which an edit placed at oauth.access_token and then took off it, still reaches that environment", async () => {
      const company = await createCompany();
      const port = await closedPort();
      const held = await createSecretThroughRoute(company.id, synthetic());
      const environment = await bindToEnvironment(company.id, port, held.id);
      expect(environment.status, JSON.stringify(environment.body?.error ?? null)).toBe(201);
      const probeSaved = () => request(environmentsApp()).post(`/api/environments/${environment.body.id}/probe`)
        .query({ companyId: company.id }).send({});
      const before = await probeSaved();
      expect(before.status, JSON.stringify(before.body?.error ?? null)).toBe(200);

      const header = await createSecretThroughRoute(company.id, synthetic());
      const created = await request(toolAccessApp()).post(`/api/companies/${company.id}/tools/connections`).send({
        name: `Header connection ${randomUUID()}`, transport: "mcp_remote", authKind: "api_key", status: "active", enabled: true,
        config: { url: "http://127.0.0.1:9/mcp" },
        credentialRefs: [{ name: "credentials.authorization", secretId: header.id, version: "latest", placement: "header", key: "Authorization", prefix: "Bearer " }],
      });
      expect(created.status, JSON.stringify(created.body?.error ?? null)).toBe(201);
      const headerRef = { secretId: header.id, versionSelector: "latest", configPath: "credentials.authorization", required: true };
      const placed = await patchConnection(created.body.id, {
        credentialSecretRefs: [headerRef, { secretId: held.id, versionSelector: "latest", configPath: "oauth.access_token", required: false, label: "OAuth access token" }],
      });
      expect(placed.status, JSON.stringify(placed.body?.error ?? null)).toBe(200);
      const takenOff = await patchConnection(created.body.id, { credentialSecretRefs: [headerRef] });
      expect(takenOff.status, JSON.stringify(takenOff.body?.error ?? null)).toBe(200);

      const after = await probeSaved();
      expect(after.status, JSON.stringify(after.body?.error ?? null)).toBe(200);
      expect(after.body).toMatchObject({ ok: before.body.ok, driver: "ssh" });
      expect((await db.select().from(companySecrets).where(eq(companySecrets.id, held.id)))[0]?.systemPurpose ?? null).toBeNull();
    });

    it("(guard) a hand-made secret an edit placed at oauth.client_secret and then took off it can still be bound and read", async () => {
      const service = await startSignInService();
      try {
        const { companyId, connectionId, port } = await signIn("shared", "new", service);
        const handMadeValue = synthetic();
        const handMade = await createSecretThroughRoute(companyId, handMadeValue, `tool_app.${randomUUID()}.oauth_client_secret`);
        const read = await readConnection(connectionId);
        const placed = await patchConnection(connectionId, {
          credentialSecretRefs: [...read.credentialSecretRefs, { secretId: handMade.id, versionSelector: "latest", configPath: "oauth.client_secret", required: false, label: "OAuth client secret" }],
        });
        expect(placed.status, JSON.stringify(placed.body?.error ?? null)).toBe(200);
        const takenOff = await patchConnection(connectionId, { credentialSecretRefs: read.credentialSecretRefs });
        expect(takenOff.status, JSON.stringify(takenOff.body?.error ?? null)).toBe(200);
        expect(await secretService(db).resolveSecretValue(companyId, handMade.id, "latest") === handMadeValue).toBe(true);
        const bound = await bindToEnvironment(companyId, port, handMade.id);
        expect(bound.status, JSON.stringify(bound.body?.error ?? null)).toBe(201);
        const probed = await readInDraftProbe(companyId, port, handMade.id);
        expect(probed.status, JSON.stringify(probed.body?.error ?? null)).toBe(200);
      } finally {
        await service.close();
      }
    });
  });

  // After each path that can take a sign-in token's refs away, Remove must
  // leave no token a new sign-in made and nothing else names, and the counts it
  // reports must match the rows it leaves. An older sign-in's tokens carry no
  // mark, so Remove cannot tell them from a hand-made secret: it keeps them,
  // restricted.
  describe("7: Remove after each such path, and what the vault keeps", () => {
    async function removeAndCount(connectionId: string, tokenIds: string[]) {
      const removed = await removeThroughRoute(connectionId);
      return {
        secretsRevoked: removed.removal.secretsRevoked,
        secretsRetainedShared: removed.removal.secretsRetainedShared,
        left: await storedSecretIds(tokenIds),
      };
    }

    const NOTHING_LEFT = { secretsRevoked: 2, secretsRetainedShared: 0, left: [] };

    it.each(combinations)("(%s, %s sign-in) an edit whose credentialSecretRefs leave out the token paths, then Remove: a new sign-in's two tokens are deleted", async (policy, made) => {
      const service = await startSignInService();
      try {
        const { companyId, connectionId, tokens, port } = await signIn(policy, made, service);
        const read = await readConnection(connectionId);
        const patch = await patchConnection(connectionId, {
          credentialSecretRefs: read.credentialSecretRefs.filter((ref) => !(TOKEN_PATHS as readonly string[]).includes(ref.configPath)),
        });
        expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBe(200);
        const after = await removeAndCount(connectionId, Object.values(tokens));
        if (made === "new") {
          expect(after).toEqual(NOTHING_LEFT);
        } else {
          // The access token is still named through its header; the refresh
          // token was named by nothing when Remove ran. Both are kept.
          expect(after).toEqual({ secretsRevoked: 0, secretsRetainedShared: 1, left: Object.values(tokens).sort() });
          expect(await uses(companyId, port, tokens)).toEqual({ "oauth.access_token": RESTRICTED, "oauth.refresh_token": RESTRICTED });
        }
      } finally {
        await service.close();
      }
    });

    it.each(["new", "older"] as const)("(shared, %s sign-in) Remove right after the sign-in", async (made) => {
      const service = await startSignInService();
      try {
        const { companyId, connectionId, tokens, port } = await signIn("shared", made, service);
        const after = await removeAndCount(connectionId, Object.values(tokens));
        if (made === "new") {
          expect(after).toEqual(NOTHING_LEFT);
        } else {
          expect(after).toEqual({ secretsRevoked: 0, secretsRetainedShared: 2, left: Object.values(tokens).sort() });
          expect(await uses(companyId, port, tokens)).toEqual({ "oauth.access_token": RESTRICTED, "oauth.refresh_token": RESTRICTED });
        }
      } finally {
        await service.close();
      }
    });

    it.each(["new", "older"] as const)("(shared, %s sign-in) an edit that renames the sign-in's header, then Remove", async (made) => {
      const service = await startSignInService();
      try {
        const { companyId, connectionId, tokens, port } = await signIn("shared", made, service);
        const read = await readConnection(connectionId);
        const header = read.credentialRefs.find((ref) => ref.name === "oauth.access_token");
        expect(header).toBeTruthy();
        const patch = await patchConnection(connectionId, {
          credentialRefs: [...read.credentialRefs.filter((ref) => ref !== header), { ...header, name: "authorization" }],
        });
        expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBe(200);
        const after = await removeAndCount(connectionId, Object.values(tokens));
        if (made === "new") {
          expect(after).toEqual(NOTHING_LEFT);
        } else {
          expect(after).toEqual({ secretsRevoked: 0, secretsRetainedShared: 2, left: Object.values(tokens).sort() });
          expect(await uses(companyId, port, tokens)).toEqual({ "oauth.access_token": RESTRICTED, "oauth.refresh_token": RESTRICTED });
        }
      } finally {
        await service.close();
      }
    });

    it.each(["new", "older"] as const)("(shared, %s sign-in) a reconnect of the access token header, then Remove", async (made) => {
      const service = await startSignInService();
      try {
        const { companyId, connectionId, tokens, port } = await signIn("shared", made, service);
        const reconnected = await request(toolAccessApp()).post(`/api/tool-connections/${connectionId}/reconnect`)
          .send({ credentialValues: { "oauth.access_token": synthetic() } });
        expect(reconnected.status, JSON.stringify(reconnected.body?.details ?? reconnected.body?.error ?? null)).toBe(200);
        const written = (await connectionRow(connectionId)).credentialSecretRefs.find((ref) => ref.configPath === "oauth.access_token")!.secretId;
        const ids = [...new Set([...Object.values(tokens), written])];
        const after = await removeAndCount(connectionId, ids);
        if (made === "new") {
          // A new sign-in's token is rotated in place: the same row.
          expect(written).toBe(tokens["oauth.access_token"]);
          expect(after).toEqual(NOTHING_LEFT);
        } else {
          // The reconnect wrote a new access token, which Remove deletes. The
          // older one it replaced and the older refresh token are kept.
          expect(written).not.toBe(tokens["oauth.access_token"]);
          expect(after).toEqual({ secretsRevoked: 1, secretsRetainedShared: 1, left: Object.values(tokens).sort() });
          expect(await uses(companyId, port, tokens)).toEqual({ "oauth.access_token": RESTRICTED, "oauth.refresh_token": RESTRICTED });
        }
      } finally {
        await service.close();
      }
    });

    it.each(["new", "older"] as const)("(shared, %s sign-in) revoking the organization grant, then Remove", async (made) => {
      const service = await startSignInService();
      try {
        const { companyId, connectionId, tokens, port } = await signIn("shared", made, service);
        const [grant] = await db.select().from(connectionGrants).where(and(
          eq(connectionGrants.connectionId, connectionId), eq(connectionGrants.kind, "organization"), eq(connectionGrants.isDefault, true)));
        const revoked = await request(toolAccessApp()).delete(`/api/tool-connections/${connectionId}/grants/${grant!.id}`);
        expect(revoked.status, JSON.stringify(revoked.body?.error ?? null)).toBe(200);
        const after = await removeAndCount(connectionId, Object.values(tokens));
        if (made === "new") {
          expect(after).toEqual(NOTHING_LEFT);
        } else {
          expect(after).toEqual({ secretsRevoked: 0, secretsRetainedShared: 2, left: Object.values(tokens).sort() });
          expect(await uses(companyId, port, tokens)).toEqual({ "oauth.access_token": RESTRICTED, "oauth.refresh_token": RESTRICTED });
        }
      } finally {
        await service.close();
      }
    });

    it("(shared, new sign-in) a cancel of the first sign-in after the callback keeps the connection, then Remove", async () => {
      const service = await startSignInService();
      try {
        const { connectionId, tokens } = await signIn("shared", "new", service, { finish: false });
        const cancelled = await request(toolAccessApp()).post(`/api/tool-connections/${connectionId}/sign-in/cancel`).send({});
        expect(cancelled.status, JSON.stringify(cancelled.body?.error ?? null)).toBe(200);
        expect(cancelled.body.abandoned).toBe(false);
        expect(await removeAndCount(connectionId, Object.values(tokens))).toEqual(NOTHING_LEFT);
      } finally {
        await service.close();
      }
    });

    // An edit that names another secret at a token path would take the
    // sign-in's token off its path while it names the new one there. A new
    // sign-in's token is the connection's own: such an edit is refused, and
    // a reconnect is the way to change it. An older sign-in's unmarked token
    // can be replaced; it is kept, restricted.
    it.each(["new", "older"] as const)("(shared, %s sign-in) an edit whose credentialSecretRefs name another secret at oauth.refresh_token, then Remove", async (made) => {
      const service = await startSignInService();
      try {
        const { companyId, connectionId, tokens, port } = await signIn("shared", made, service);
        const other = await createSecretThroughRoute(companyId, synthetic());
        const read = await readConnection(connectionId);
        const patch = await patchConnection(connectionId, {
          credentialSecretRefs: read.credentialSecretRefs.map((ref) => ref.configPath === "oauth.refresh_token" ? { ...ref, secretId: other.id } : ref),
        });
        if (made === "new") {
          expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBe(422);
          expect(patch.body?.details?.code).toBe("sign_in_token_replaced");
          for (const path of TOKEN_PATHS) expect(await markedAt(connectionId, path, tokens[path]!)).toEqual([true, true]);
          expect(await removeAndCount(connectionId, [...Object.values(tokens), other.id])).toEqual({ ...NOTHING_LEFT, left: [other.id] });
        } else {
          expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBe(200);
          const after = await removeAndCount(connectionId, Object.values(tokens));
          // Retained: the access token and the other secret, which Remove
          // sees; the replaced refresh token was named by nothing then.
          expect(after).toEqual({ secretsRevoked: 0, secretsRetainedShared: 2, left: Object.values(tokens).sort() });
          expect(await uses(companyId, port, tokens)).toEqual({ "oauth.access_token": RESTRICTED, "oauth.refresh_token": RESTRICTED });
        }
      } finally {
        await service.close();
      }
    });

    it.each(["new", "older"] as const)("(shared, %s sign-in) an edit whose credentialRefs name another secret on the oauth.access_token header, then Remove", async (made) => {
      const service = await startSignInService();
      try {
        const { companyId, connectionId, tokens, port } = await signIn("shared", made, service);
        const other = await createSecretThroughRoute(companyId, synthetic());
        const read = await readConnection(connectionId);
        const patch = await patchConnection(connectionId, {
          credentialRefs: read.credentialRefs.map((ref) => ref.name === "oauth.access_token" ? { ...ref, secretId: other.id } : ref),
        });
        if (made === "new") {
          expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBe(422);
          expect(patch.body?.details?.code).toBe("sign_in_token_replaced");
          for (const path of TOKEN_PATHS) expect(await markedAt(connectionId, path, tokens[path]!)).toEqual([true, true]);
          await expectAgentCallReachesService(companyId, connectionId, service);
          expect(await removeAndCount(connectionId, [...Object.values(tokens), other.id])).toEqual({ ...NOTHING_LEFT, left: [other.id] });
        } else {
          expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBe(200);
          const after = await removeAndCount(connectionId, Object.values(tokens));
          // Retained: the refresh token and the other secret, which Remove
          // sees; the replaced access token was named by nothing then.
          expect(after).toEqual({ secretsRevoked: 0, secretsRetainedShared: 2, left: Object.values(tokens).sort() });
          expect(await uses(companyId, port, tokens)).toEqual({ "oauth.access_token": RESTRICTED, "oauth.refresh_token": RESTRICTED });
        }
      } finally {
        await service.close();
      }
    });

    it("(shared) the start-up backfill of an older release's tokens, then Remove: they carry no mark, so both are kept and restricted", async () => {
      const company = await createCompany();
      const port = await closedPort();
      const [application] = await db.insert(toolApplications).values({
        companyId: company.id, applicationKey: `older-oauth-${randomUUID()}`, name: `Older OAuth ${randomUUID()}`,
        type: "mcp_http", status: "active",
      }).returning();
      const oauth = { provider: "older", access_token: synthetic(), refresh_token: synthetic(), expiresAt: "2099-01-01T00:00:00.000Z" };
      const [connection] = await db.insert(toolConnections).values({
        companyId: company.id, applicationId: application!.id, name: `Older OAuth connection ${randomUUID()}`,
        uid: `test/${randomUUID()}`, transport: "mcp_remote", authKind: "oauth", status: "active", enabled: true,
        config: { url: "http://127.0.0.1:9/mcp", oauth }, transportConfig: { url: "http://127.0.0.1:9/mcp", oauth },
        credentialSecretRefs: [], credentialRefs: [],
      }).returning();
      await backfillLegacyToolOAuthTokens(db);
      const refs = (await connectionRow(connection!.id)).credentialSecretRefs;
      const tokens = Object.fromEntries(TOKEN_PATHS.map((path) => [path, refs.find((ref) => ref.configPath === path)!.secretId]));
      const after = await removeAndCount(connection!.id, Object.values(tokens));
      expect(after).toEqual({ secretsRevoked: 0, secretsRetainedShared: 2, left: Object.values(tokens).sort() });
      expect(await uses(company.id, port, tokens)).toEqual({ "oauth.access_token": RESTRICTED, "oauth.refresh_token": RESTRICTED });
    });
  });
});
