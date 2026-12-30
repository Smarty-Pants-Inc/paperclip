import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import { isDeepStrictEqual } from "node:util";
import express from "express";
import { and, eq, inArray } from "drizzle-orm";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  companies,
  companyMemberships,
  companySecretBindings,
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
import { managedAgentProfileRoutes } from "../routes/managed-agent-profiles.js";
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

  // The connection's two lists, every grant of it and its bindings, as one
  // comparable value: what a refused write must leave as it was.
  async function storedState(connectionId: string) {
    const row = await connectionRow(connectionId);
    const grants = (await db.select().from(connectionGrants).where(eq(connectionGrants.connectionId, connectionId)))
      .map((grant) => ({ id: grant.id, kind: grant.kind, status: grant.status, isDefault: grant.isDefault, credentialSecretRefs: grant.credentialSecretRefs }))
      .sort((left, right) => left.id.localeCompare(right.id));
    const bindings = (await db.select().from(companySecretBindings).where(and(
      eq(companySecretBindings.targetType, "tool_connection"), eq(companySecretBindings.targetId, connectionId))))
      .map((binding) => `${binding.configPath}=${binding.secretId}@${binding.versionSelector}:${binding.label ?? ""}`).sort();
    return { credentialRefs: row.credentialRefs, credentialSecretRefs: row.credentialSecretRefs, grants, bindings };
  }

  // Remove, the counts it reports, and which of the given secrets are still stored.
  async function removeAndCount(connectionId: string, tokenIds: string[]) {
    const removed = await removeThroughRoute(connectionId);
    return {
      secretsRevoked: removed.removal.secretsRevoked,
      secretsRetainedShared: removed.removal.secretsRetainedShared,
      left: await storedSecretIds(tokenIds),
    };
  }

  const NOTHING_LEFT = { secretsRevoked: 2, secretsRetainedShared: 0, left: [] };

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
    it.each(combinations)("(%s, %s sign-in) a new sign-in's token refs stay; an older one's go to the connection's revoked grant; no token can be bound or read without a binding", async (policy, made) => {
      const service = await startSignInService();
      try {
        const { companyId, connectionId, tokens, port } = await signIn(policy, made, service);
        const read = await readConnection(connectionId);
        const patch = await patchConnection(connectionId, {
          credentialSecretRefs: read.credentialSecretRefs.filter((ref) => !(TOKEN_PATHS as readonly string[]).includes(ref.configPath)),
        });
        expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBe(200);
        // The edit keeps a ref the connection marked as its own sign-in's, so
        // the connection still names a new sign-in's refresh token at its path.
        // An older sign-in's unmarked ref goes from the connection, and only
        // the connection's revoked grant names the token there.
        const connectionNames = (await connectionRow(connectionId)).credentialSecretRefs.some((ref) => ref.secretId === tokens["oauth.refresh_token"]);
        expect(connectionNames).toBe(made === "new");
        expect((await namedAtTokenPaths(companyId)).has(tokens["oauth.refresh_token"]!)).toBe(true);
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
    it.each(combinations)("(%s, %s sign-in) both tokens stay restricted after the edit; Remove then deletes both", async (policy, made) => {
      const service = await startSignInService();
      try {
        const { companyId, connectionId, tokens, port } = await signIn(policy, made, service);
        const patch = await patchConnection(connectionId, { credentialRefs: [] });
        expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBe(200);
        expect(await uses(companyId, port, tokens)).toEqual({ "oauth.access_token": RESTRICTED, "oauth.refresh_token": RESTRICTED });

        expect(await removeAndCount(connectionId, Object.values(tokens))).toEqual(NOTHING_LEFT);
      } finally {
        await service.close();
      }
    });
  });

  // The rename would name the access token at a second path. A sign-in's token
  // is named only at its own path, so that edit is refused and changes nothing.
  describe("3: an edit that renames the sign-in's header", () => {
    it.each(["new", "older"] as const)("(shared, %s sign-in) the agent call still sends the access token, and neither token can be bound or read without a binding", async (made) => {
      const service = await startSignInService();
      try {
        const { companyId, connectionId, tokens, port } = await signIn("shared", made, service);
        const read = await readConnection(connectionId);
        const header = read.credentialRefs.find((ref) => ref.name === "oauth.access_token");
        expect(header).toBeTruthy();
        const before = await storedState(connectionId);
        const patch = await patchConnection(connectionId, {
          credentialRefs: [...read.credentialRefs.filter((ref) => ref !== header), { ...header, name: "authorization" }],
        });
        expect([patch.status, patch.body?.details?.code], JSON.stringify(patch.body?.error ?? null)).toEqual([422, "sign_in_token_named_elsewhere"]);
        expect(await storedState(connectionId)).toEqual(before);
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
      expect((await connectionRow(connection!.id)).credentialSecretRefs.some((ref) => ref.secretId === tokens["oauth.refresh_token"])).toBe(false);
      expect((await namedAtTokenPaths(company.id)).has(tokens["oauth.refresh_token"]!)).toBe(true);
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

    it("(guard) a hand-made secret an environment holds, which a new connection named at oauth.access_token and an edit then took off it, still reaches that environment", async () => {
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
      const headerRef = { secretId: header.id, versionSelector: "latest", configPath: "credentials.authorization", required: true };
      const created = await request(toolAccessApp()).post(`/api/companies/${company.id}/tools/connections`).send({
        name: `Header connection ${randomUUID()}`, transport: "mcp_remote", authKind: "api_key", status: "active", enabled: true,
        config: { url: "http://127.0.0.1:9/mcp" },
        credentialRefs: [{ name: "credentials.authorization", secretId: header.id, version: "latest", placement: "header", key: "Authorization", prefix: "Bearer " }],
        credentialSecretRefs: [headerRef, { secretId: held.id, versionSelector: "latest", configPath: "oauth.access_token", required: false, label: "OAuth access token" }],
      });
      expect(created.status, JSON.stringify(created.body?.error ?? null)).toBe(201);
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
        const handMade = await createSecretThroughRoute(companyId, handMadeValue);
        const read = await readConnection(connectionId);
        const placed = await patchConnection(connectionId, {
          credentialSecretRefs: [...read.credentialSecretRefs, { secretId: handMade.id, versionSelector: "latest", configPath: "oauth.client_secret", required: false, label: "OAuth client secret" }],
        });
        expect(placed.status, JSON.stringify(placed.body?.error ?? null)).toBe(200);
        // Its key moves to setup's namespace while the connection names it.
        const renamed = await request(secretsApp()).patch(`/api/secrets/${handMade.id}`).send({ key: `tool_app.${randomUUID()}.oauth_client_secret` });
        expect(renamed.status, JSON.stringify(renamed.body?.error ?? null)).toBe(200);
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
  // leave no token that nothing else names, whether this release's sign-in made
  // it or an older one's, and the counts it reports must match the rows it
  // leaves.
  describe("7: Remove after each such path, and what the vault keeps", () => {
    it.each(combinations)("(%s, %s sign-in) an edit whose credentialSecretRefs leave out the token paths, then Remove: both tokens are deleted", async (policy, made) => {
      const service = await startSignInService();
      try {
        const { connectionId, tokens } = await signIn(policy, made, service);
        const read = await readConnection(connectionId);
        const patch = await patchConnection(connectionId, {
          credentialSecretRefs: read.credentialSecretRefs.filter((ref) => !(TOKEN_PATHS as readonly string[]).includes(ref.configPath)),
        });
        expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBe(200);
        expect(await removeAndCount(connectionId, Object.values(tokens))).toEqual(NOTHING_LEFT);
      } finally {
        await service.close();
      }
    });

    it.each(["new", "older"] as const)("(shared, %s sign-in) Remove right after the sign-in", async (made) => {
      const service = await startSignInService();
      try {
        const { connectionId, tokens } = await signIn("shared", made, service);
        expect(await removeAndCount(connectionId, Object.values(tokens))).toEqual(NOTHING_LEFT);
      } finally {
        await service.close();
      }
    });

    it.each(["new", "older"] as const)("(shared, %s sign-in) an edit that renames the sign-in's header, then Remove", async (made) => {
      const service = await startSignInService();
      try {
        const { connectionId, tokens } = await signIn("shared", made, service);
        const read = await readConnection(connectionId);
        const header = read.credentialRefs.find((ref) => ref.name === "oauth.access_token");
        expect(header).toBeTruthy();
        const patch = await patchConnection(connectionId, {
          credentialRefs: [...read.credentialRefs.filter((ref) => ref !== header), { ...header, name: "authorization" }],
        });
        expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBe(422);
        expect(await removeAndCount(connectionId, Object.values(tokens))).toEqual(NOTHING_LEFT);
      } finally {
        await service.close();
      }
    });

    it.each(["new", "older"] as const)("(shared, %s sign-in) a reconnect of the access token header, then Remove", async (made) => {
      const service = await startSignInService();
      try {
        const { connectionId, tokens } = await signIn("shared", made, service);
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
          // The reconnect wrote a new access token. Remove deletes it, the
          // older one it replaced and the older refresh token.
          expect(written).not.toBe(tokens["oauth.access_token"]);
          expect(after).toEqual({ ...NOTHING_LEFT, secretsRevoked: 3 });
        }
      } finally {
        await service.close();
      }
    });

    it.each(["new", "older"] as const)("(shared, %s sign-in) revoking the organization grant, then Remove", async (made) => {
      const service = await startSignInService();
      try {
        const { connectionId, tokens } = await signIn("shared", made, service);
        const [grant] = await db.select().from(connectionGrants).where(and(
          eq(connectionGrants.connectionId, connectionId), eq(connectionGrants.kind, "organization"), eq(connectionGrants.isDefault, true)));
        const revoked = await request(toolAccessApp()).delete(`/api/tool-connections/${connectionId}/grants/${grant!.id}`);
        expect(revoked.status, JSON.stringify(revoked.body?.error ?? null)).toBe(200);
        expect(await removeAndCount(connectionId, Object.values(tokens))).toEqual(NOTHING_LEFT);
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
    // can be replaced; Remove deletes it all the same.
    it.each(["new", "older"] as const)("(shared, %s sign-in) an edit whose credentialSecretRefs name another secret at oauth.refresh_token, then Remove", async (made) => {
      const service = await startSignInService();
      try {
        const { companyId, connectionId, tokens } = await signIn("shared", made, service);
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
          // Retained: the other secret, which a person made.
          expect(await removeAndCount(connectionId, [...Object.values(tokens), other.id])).toEqual({ secretsRevoked: 2, secretsRetainedShared: 1, left: [other.id] });
        }
      } finally {
        await service.close();
      }
    });

    it.each(["new", "older"] as const)("(shared, %s sign-in) an edit whose credentialRefs name another secret on the oauth.access_token header, then Remove", async (made) => {
      const service = await startSignInService();
      try {
        const { companyId, connectionId, tokens } = await signIn("shared", made, service);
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
          // Retained: the other secret, which a person made.
          expect(await removeAndCount(connectionId, [...Object.values(tokens), other.id])).toEqual({ secretsRevoked: 2, secretsRetainedShared: 1, left: [other.id] });
        }
      } finally {
        await service.close();
      }
    });

    it("(shared) the start-up backfill of an older release's tokens, then Remove: their keys are their own, so both are kept and restricted", async () => {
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

  // A connection's own sign-in token is named only at its own path: the access
  // token at oauth.access_token (its secret ref and the header there), the
  // refresh token at oauth.refresh_token. A write that would name it anywhere
  // else (another header or secret ref of the connection, another connection,
  // an installation grant, a Managed Agent profile) is refused before it
  // stores anything, and so is an edit whose lists name another secret at a
  // path where the connection's own token is named. Otherwise a reconnect finds
  // the token held at that second place and writes a new one beside it, while
  // the old one stays in use.
  // Each case ends with Remove and a count of the vault.
  describe("8: a sign-in's token is named only at its own path", () => {
    function secondHeader(secretId: string, name = "headers.x-extra-key", key = "X-Extra-Key") {
      return { name, secretId, version: "latest", placement: "header", key, prefix: null };
    }

    async function reconnectAccessToken(connectionId: string) {
      const reconnected = await request(toolAccessApp()).post(`/api/tool-connections/${connectionId}/reconnect`)
        .send({ credentialValues: { "oauth.access_token": synthetic() } });
      expect(reconnected.status, JSON.stringify(reconnected.body?.details ?? reconnected.body?.error ?? null)).toBe(200);
      return (await connectionRow(connectionId)).credentialSecretRefs.find((ref) => ref.configPath === "oauth.access_token")!.secretId;
    }

    // A write's answer, its code, and whether the connection, its grants and
    // its bindings are as they were before it.
    async function answer(response: { status: number; body?: { details?: { code?: string } } }, connectionId: string, before: Awaited<ReturnType<typeof storedState>>) {
      return { status: response.status, code: response.body?.details?.code ?? null, unchanged: isDeepStrictEqual(await storedState(connectionId), before) };
    }

    const REFUSED_ELSEWHERE = { status: 422, code: "sign_in_token_named_elsewhere", unchanged: true };
    // Another connection is refused by the address rule, which holds for every saved sign-in.
    const REFUSED_FOR_ANOTHER_APP = { status: 409, code: "credential_destination_changed", unchanged: true };

    it.each(["shared", "per_user_with_fallback"] as const)("(%s, new sign-in) an edit that adds a second header naming the access token is refused and stores nothing; a reconnect then rotates the token in place, and Remove deletes both tokens", async (policy) => {
      const service = await startSignInService();
      try {
        const { connectionId, tokens } = await signIn(policy, "new", service);
        const read = await readConnection(connectionId);
        const before = await storedState(connectionId);
        const added = await answer(await patchConnection(connectionId, {
          credentialRefs: [...read.credentialRefs, secondHeader(tokens["oauth.access_token"]!)],
        }), connectionId, before);
        const written = await reconnectAccessToken(connectionId);
        const after = await removeAndCount(connectionId, [...new Set([...Object.values(tokens), written])]);
        expect({ added, rotatedInPlace: written === tokens["oauth.access_token"], after })
          .toEqual({ added: REFUSED_ELSEWHERE, rotatedInPlace: true, after: NOTHING_LEFT });
      } finally {
        await service.close();
      }
    });

    it.each(["shared", "per_user_with_fallback"] as const)("(%s, new sign-in) one edit that names another secret on the oauth.access_token header and sends an empty credentialSecretRefs is refused and stores nothing; the agent call still sends the access token, and Remove deletes both tokens and keeps the other secret", async (policy) => {
      const service = await startSignInService();
      try {
        const { companyId, connectionId, tokens } = await signIn(policy, "new", service);
        const other = await createSecretThroughRoute(companyId, synthetic());
        const read = await readConnection(connectionId);
        const before = await storedState(connectionId);
        const edit = await answer(await patchConnection(connectionId, {
          credentialRefs: read.credentialRefs.map((ref) => ref.name === "oauth.access_token" ? { ...ref, secretId: other.id } : ref),
          credentialSecretRefs: [],
        }), connectionId, before);
        expect(edit).toEqual({ status: 422, code: "sign_in_token_replaced", unchanged: true });
        await expectAgentCallReachesService(companyId, connectionId, service);
        expect(await removeAndCount(connectionId, [...Object.values(tokens), other.id])).toEqual({ ...NOTHING_LEFT, left: [other.id] });
      } finally {
        await service.close();
      }
    });

    type Read = Awaited<ReturnType<typeof readConnection>>;
    type Tokens = Record<string, string>;
    const namingsElsewhere: Record<string, (read: Read, tokens: Tokens) => Record<string, unknown>> = {
      "a second header naming the refresh token": (read, tokens) => ({
        credentialRefs: [...read.credentialRefs, secondHeader(tokens["oauth.refresh_token"]!, "headers.x-refresh", "X-Refresh")],
      }),
      "a credentialSecretRefs entry naming the refresh token at another path": (read, tokens) => ({
        credentialSecretRefs: [...read.credentialSecretRefs, { secretId: tokens["oauth.refresh_token"]!, versionSelector: "latest", configPath: "custom.copy", required: false }],
      }),
      "a credentialSecretRefs entry naming the access token at another path": (read, tokens) => ({
        credentialSecretRefs: [...read.credentialSecretRefs, { secretId: tokens["oauth.access_token"]!, versionSelector: "latest", configPath: "custom.copy", required: false }],
      }),
      "both lists, the headers with a second one naming the access token": (read, tokens) => ({
        credentialRefs: [...read.credentialRefs, secondHeader(tokens["oauth.access_token"]!)],
        credentialSecretRefs: read.credentialSecretRefs,
      }),
    };

    it.each(Object.keys(namingsElsewhere))("(shared, new sign-in) an edit that sends %s is refused and stores nothing; after a reconnect, Remove deletes both tokens", async (form) => {
      const service = await startSignInService();
      try {
        const { connectionId, tokens } = await signIn("shared", "new", service);
        const before = await storedState(connectionId);
        const edit = await answer(await patchConnection(connectionId, namingsElsewhere[form]!(await readConnection(connectionId), tokens)), connectionId, before);
        const written = await reconnectAccessToken(connectionId);
        const after = await removeAndCount(connectionId, [...new Set([...Object.values(tokens), written])]);
        expect({ edit, rotatedInPlace: written === tokens["oauth.access_token"], after })
          .toEqual({ edit: REFUSED_ELSEWHERE, rotatedInPlace: true, after: NOTHING_LEFT });
      } finally {
        await service.close();
      }
    });

    it.each(["create", "edit"] as const)("(shared, new sign-in) another connection that names this sign-in's access token, by %s, is refused and stores nothing; a reconnect then rotates the token in place, and Remove deletes both tokens", async (route) => {
      const service = await startSignInService();
      try {
        const { companyId, connectionId, tokens } = await signIn("shared", "new", service);
        const accessToken = tokens["oauth.access_token"]!;
        const own = await createSecretThroughRoute(companyId, synthetic());
        const header = (secretId: string) => ({ name: "credentials.authorization", secretId, version: "latest", placement: "header", key: "Authorization", prefix: "Bearer " });
        const create = (secretId: string) => request(toolAccessApp()).post(`/api/companies/${companyId}/tools/connections`).send({
          name: `Other connection ${randomUUID()}`, transport: "mcp_remote", authKind: "api_key", status: "active", enabled: true,
          config: { url: "http://127.0.0.1:9/mcp" }, credentialRefs: [header(secretId)],
        });
        const connectionCount = async () => (await db.select({ id: toolConnections.id }).from(toolConnections)
          .where(eq(toolConnections.companyId, companyId))).length;
        let named: { status: number; code: string | null; unchanged: boolean };
        let other: string | null = null;
        if (route === "create") {
          const count = await connectionCount();
          const created = await create(accessToken);
          if (created.status === 201) other = created.body.id as string;
          named = { status: created.status, code: created.body?.details?.code ?? null, unchanged: await connectionCount() === count };
        } else {
          const created = await create(own.id);
          expect(created.status, JSON.stringify(created.body?.error ?? null)).toBe(201);
          other = created.body.id as string;
          const before = await storedState(other);
          named = await answer(await patchConnection(other, { credentialRefs: [header(accessToken)] }), other, before);
        }
        const written = await reconnectAccessToken(connectionId);
        // The other connection lets go of the token, where it named it.
        if (other && (await connectionRow(other)).credentialRefs.some((ref) => ref.secretId === accessToken)) {
          const letGo = await patchConnection(other, { credentialRefs: [header(own.id)] });
          expect(letGo.status, JSON.stringify(letGo.body?.error ?? null)).toBe(200);
        }
        const after = await removeAndCount(connectionId, [...new Set([...Object.values(tokens), written])]);
        expect({ named, rotatedInPlace: written === accessToken, after })
          .toEqual({ named: REFUSED_FOR_ANOTHER_APP, rotatedInPlace: true, after: NOTHING_LEFT });
      } finally {
        await service.close();
      }
    });

    it("(shared, new sign-in) an installation grant that names this sign-in's access token is refused and stores nothing; a reconnect then rotates the token in place, and Remove deletes both tokens", async () => {
      const service = await startSignInService();
      try {
        const { connectionId, tokens } = await signIn("shared", "new", service);
        const before = await storedState(connectionId);
        const installation = await answer(await request(toolAccessApp()).post(`/api/tool-connections/${connectionId}/grants/installations`).send({
          credentialSecretRefs: [{ secretId: tokens["oauth.access_token"]!, versionSelector: "latest", configPath: "credentials.installation", required: true }],
        }), connectionId, before);
        const written = await reconnectAccessToken(connectionId);
        // The installation grant is revoked, where one was added.
        for (const grant of await db.select().from(connectionGrants).where(and(
          eq(connectionGrants.connectionId, connectionId), eq(connectionGrants.isDefault, false), eq(connectionGrants.status, "active")))) {
          const revoked = await request(toolAccessApp()).delete(`/api/tool-connections/${connectionId}/grants/${grant.id}`);
          expect(revoked.status, JSON.stringify(revoked.body?.error ?? null)).toBe(200);
        }
        const after = await removeAndCount(connectionId, [...new Set([...Object.values(tokens), written])]);
        expect({ installation, rotatedInPlace: written === tokens["oauth.access_token"], after })
          .toEqual({ installation: REFUSED_ELSEWHERE, rotatedInPlace: true, after: NOTHING_LEFT });
      } finally {
        await service.close();
      }
    });

    it("(shared, new sign-in) a Managed Agent profile that names this sign-in's access token as its key is refused; a reconnect then rotates the token in place, and Remove deletes both tokens", async () => {
      const service = await startSignInService();
      try {
        const { companyId, connectionId, tokens } = await signIn("shared", "new", service);
        const own = await createSecretThroughRoute(companyId, synthetic());
        const profileKey = `synthetic_profile_${randomUUID().slice(0, 8)}`;
        const saveProfile = (apiKeySecretId: string) => request(boardApp(managedAgentProfileRoutes(db)))
          .post(`/api/companies/${companyId}/managed-agent-profiles`).send({
            profileKey, displayName: "Synthetic profile", anthropicAgentId: "agent_synthetic", agentVersion: "1",
            environmentId: "env_synthetic", apiKeySecretId, enabled: false,
          });
        const named = await saveProfile(tokens["oauth.access_token"]!);
        const written = await reconnectAccessToken(connectionId);
        // The profile moves to another key, where it named the token.
        if (named.status === 201) {
          const moved = await saveProfile(own.id);
          expect(moved.status, JSON.stringify(moved.body?.error ?? null)).toBe(201);
        }
        const after = await removeAndCount(connectionId, [...new Set([...Object.values(tokens), written])]);
        expect({ named: named.status, rotatedInPlace: written === tokens["oauth.access_token"], after })
          .toEqual({ named: 422, rotatedInPlace: true, after: NOTHING_LEFT });
      } finally {
        await service.close();
      }
    });

    // A connection may name a secret at a token path that a profile has as its
    // key already. The profile goes on with the key it has.
    it.each(["shared", "per_user"] as const)("(%s) a Managed Agent profile whose key a connection has named at a token path since is saved with that key, under a new name too; another profile can't name it, nor can the profile come back to it", async (policy) => {
      const service = await startSignInService();
      try {
        const { companyId } = await signIn("shared", "new", service);
        const key = await createSecretThroughRoute(companyId, synthetic()), other = await createSecretThroughRoute(companyId, synthetic());
        const own = `synthetic_profile_${randomUUID().slice(0, 8)}`;
        const saveProfile = async (profileKey: string, displayName: string, apiKeySecretId: string) => (await request(boardApp(managedAgentProfileRoutes(db)))
          .post(`/api/companies/${companyId}/managed-agent-profiles`).send({
            profileKey, displayName, anthropicAgentId: "agent_synthetic", agentVersion: "1", environmentId: "env_synthetic", apiKeySecretId, enabled: false,
          })).status;
        const before = await saveProfile(own, "First name", key.id);
        const named = await request(toolAccessApp()).post(`/api/companies/${companyId}/tools/connections`).send({
          name: `Names the key ${randomUUID()}`, transport: "mcp_remote", authKind: "oauth", credentialPolicy: policy, status: "active", enabled: true,
          config: { url: `${service.origin}/mcp` }, credentialSecretRefs: [{ secretId: key.id, versionSelector: "latest", configPath: "oauth.access_token", required: true }],
        });
        expect(named.status, JSON.stringify(named.body?.error ?? null)).toBe(201);
        expect({
          before, unchanged: await saveProfile(own, "First name", key.id), renamed: await saveProfile(own, "Second name", key.id),
          another: await saveProfile(`${own}_2`, "Another profile", key.id), moved: await saveProfile(own, "Second name", other.id), back: await saveProfile(own, "Second name", key.id),
        }).toEqual({ before: 201, unchanged: 201, renamed: 201, another: 422, moved: 201, back: 422 });
      } finally {
        await service.close();
      }
    });

    // A row written before this rule, by an earlier build of this change, can
    // already name the access token on a second header: what such a build's
    // accepted edit stored on the connection, its grant and its bindings.
    async function asAnEarlierBuildLeftASecondHeader(companyId: string, connectionId: string, accessToken: string) {
      const second = { secretId: accessToken, versionSelector: "latest" as const, configPath: "headers.x-extra-key", required: true };
      const row = await connectionRow(connectionId);
      await db.update(toolConnections).set({
        credentialRefs: [...row.credentialRefs, secondHeader(accessToken) as (typeof row.credentialRefs)[number]],
        credentialSecretRefs: [...row.credentialSecretRefs, second],
      }).where(eq(toolConnections.id, connectionId));
      for (const grant of await db.select().from(connectionGrants).where(eq(connectionGrants.connectionId, connectionId))) {
        await db.update(connectionGrants).set({ credentialSecretRefs: [...grant.credentialSecretRefs, second] }).where(eq(connectionGrants.id, grant.id));
      }
      await db.insert(companySecretBindings).values({
        companyId, secretId: accessToken, targetType: "tool_connection", targetId: connectionId, configPath: second.configPath,
        versionSelector: "latest", required: true, label: null, projectionClass: "unclassified", projectionAllowlistKey: null,
      });
    }

    // An edit that leaves that naming as it was is not refused for it: the
    // rule reads what the edit sends against what the row holds.
    it("(guard, shared, new sign-in) on a row that already names the access token on a second header, edits that send its lists back, or change only another path, answer 200 and store what they send", async () => {
      const service = await startSignInService();
      try {
        const { companyId, connectionId, tokens } = await signIn("shared", "new", service);
        const accessToken = tokens["oauth.access_token"]!;
        await asAnEarlierBuildLeftASecondHeader(companyId, connectionId, accessToken);
        const read = await readConnection(connectionId);
        for (const body of [
          { credentialRefs: read.credentialRefs, credentialSecretRefs: read.credentialSecretRefs },
          { credentialRefs: read.credentialRefs },
          { credentialSecretRefs: read.credentialSecretRefs },
        ]) {
          const before = await storedState(connectionId);
          expect(await answer(await patchConnection(connectionId, body), connectionId, before)).toEqual({ status: 200, code: null, unchanged: true });
        }
        const other = await createSecretThroughRoute(companyId, synthetic());
        const added = await patchConnection(connectionId, { credentialRefs: [...read.credentialRefs, secondHeader(other.id, "headers.x-other-key", "X-Other-Key")] });
        expect(added.status, JSON.stringify(added.body?.error ?? null)).toBe(200);
        const stored = await connectionRow(connectionId);
        expect(stored.credentialRefs.map((ref) => `${ref.name}=${ref.secretId}`).sort())
          .toEqual([`headers.x-extra-key=${accessToken}`, `headers.x-other-key=${other.id}`, `oauth.access_token=${accessToken}`].sort());
      } finally {
        await service.close();
      }
    });

    // On such a row a reconnect still rotates the token in place, as a token
    // refresh does: only something outside the connection keeps it from that.
    // Both headers then name the one token, and Remove deletes it.
    it.each(["kept", "dropped"] as const)("(shared, new sign-in) on a row that already names the access token on a second header, a reconnect rotates the token in place, and after the second header is %s, Remove deletes both tokens", async (form) => {
      const service = await startSignInService();
      try {
        const { companyId, connectionId, tokens } = await signIn("shared", "new", service);
        const accessToken = tokens["oauth.access_token"]!;
        await asAnEarlierBuildLeftASecondHeader(companyId, connectionId, accessToken);
        const written = await reconnectAccessToken(connectionId);
        if (form === "dropped") {
          const read = await readConnection(connectionId);
          const dropped = await patchConnection(connectionId, { credentialRefs: read.credentialRefs.filter((ref) => ref.name !== "headers.x-extra-key") });
          expect(dropped.status, JSON.stringify(dropped.body?.error ?? null)).toBe(200);
        }
        const after = await removeAndCount(connectionId, [...new Set([...Object.values(tokens), written])]);
        expect({ rotatedInPlace: written === accessToken, after }).toEqual({ rotatedInPlace: true, after: NOTHING_LEFT });
      } finally {
        await service.close();
      }
    });
  });

  // The path alone makes a secret a sign-in's token: its ref there may carry
  // the connection's mark or not. What a row already holds can be sent back.
  describe("9: a sign-in's token is named only at its own path, with or without a mark on its ref", () => {
    it.each(combinations)("(%s, %s sign-in) a second header, another path, an installation grant, another connection at the same address and a Managed Agent profile are each refused and store nothing; the lists sent back as they are answer 200", async (policy, made) => {
      const service = await startSignInService();
      try {
        const { companyId, connectionId, tokens } = await signIn(policy, made, service);
        const token = tokens["oauth.access_token"]!;
        const header = (secretId: string, name: string, key: string) => ({ name, secretId, version: "latest", placement: "header", key, prefix: null });
        const otherBody = (secretId: string) => ({
          name: `Other connection ${randomUUID()}`, transport: "mcp_remote", authKind: "api_key", status: "active", enabled: true,
          config: { url: `${service.origin}/mcp` }, credentialRefs: [header(secretId, "credentials.authorization", "Authorization")],
        });
        const create = (secretId: string) => request(toolAccessApp()).post(`/api/companies/${companyId}/tools/connections`).send(otherBody(secretId));
        const other = await create((await createSecretThroughRoute(companyId, synthetic())).id);
        expect(other.status, JSON.stringify(other.body?.error ?? null)).toBe(201);
        const stored = async () => ({
          own: await storedState(connectionId), other: await storedState(other.body.id),
          connections: (await db.select({ id: toolConnections.id }).from(toolConnections).where(eq(toolConnections.companyId, companyId))).length,
          applications: (await db.select({ id: toolApplications.id }).from(toolApplications).where(eq(toolApplications.companyId, companyId))).length,
        });
        const before = await stored();
        const read = await readConnection(connectionId);
        const elsewhere = { secretId: token, versionSelector: "latest", configPath: "custom.copy", required: false };
        const answers = {
          secondHeader: await patchConnection(connectionId, { credentialRefs: [...read.credentialRefs, header(token, "headers.x-extra-key", "X-Extra-Key")] }),
          anotherPath: await patchConnection(connectionId, { credentialSecretRefs: [...read.credentialSecretRefs, elsewhere] }),
          installation: await request(toolAccessApp()).post(`/api/tool-connections/${connectionId}/grants/installations`).send({ credentialSecretRefs: [elsewhere] }),
          createdElsewhere: await create(token),
          editedElsewhere: await patchConnection(other.body.id, { credentialRefs: [header(token, "credentials.authorization", "Authorization")] }),
          profile: await request(boardApp(managedAgentProfileRoutes(db))).post(`/api/companies/${companyId}/managed-agent-profiles`).send({
            profileKey: `synthetic_${randomUUID().slice(0, 8)}`, displayName: "Synthetic profile", anthropicAgentId: "agent_synthetic", agentVersion: "1",
            environmentId: "env_synthetic", apiKeySecretId: token, enabled: false,
          }),
        };
        const elsewhereRefused = "422 sign_in_token_named_elsewhere";
        // The address rule comes first where the secret carries a sign-in's purpose.
        const onAnother = made === "new" ? "409 credential_destination_changed" : elsewhereRefused;
        expect(Object.fromEntries(Object.entries(answers).map(([name, { status, body }]) => [name, `${status} ${body?.details?.code ?? ""}`.trim()]))).toEqual({
          secondHeader: elsewhereRefused, anotherPath: elsewhereRefused, installation: elsewhereRefused,
          createdElsewhere: onAnother, editedElsewhere: onAnother, profile: "422",
        });
        expect(await stored()).toEqual(before);
        for (const body of [{ credentialRefs: read.credentialRefs, credentialSecretRefs: read.credentialSecretRefs }, { credentialRefs: read.credentialRefs }])
          expect((await patchConnection(connectionId, body)).status).toBe(200);
      } finally {
        await service.close();
      }
    });
  });
});
