import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import express from "express";
import { and, eq } from "drizzle-orm";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  companies,
  companySecrets,
  connectionGrants,
  createDb,
  heartbeatRuns,
  issues,
  projects,
  toolConnections,
  toolProfileBindings,
  toolProfiles,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { secretRoutes } from "../routes/secrets.js";
import { toolAccessRoutes } from "../routes/tool-access.js";
import { toolGatewayRoutes } from "../routes/tool-gateway.js";
import { createToolGatewayService } from "../services/tool-gateway.js";
import { secretService } from "../services/secrets.js";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";

// A shared connection's agent calls take a header credential only from its
// default organization grant. These cases drive the real create, PATCH and
// reconnect routes, then make an agent call through the gateway route against
// a local MCP server that records the headers it receives.

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

type Db = ReturnType<typeof createDb>;

const HEADER_PATH = "credentials.authorization";
const SIGNING_SECRET = "organization-grant-follows-connection-test";

async function createCompany(db: Db) {
  return db
    .insert(companies)
    .values({
      name: `Grant sync ${randomUUID()}`,
      issuePrefix: `GS${randomUUID().slice(0, 6).toUpperCase()}`,
    })
    .returning()
    .then((rows) => rows[0]!);
}

type RecordedRequest = {
  headers: Record<string, string | string[] | undefined>;
  body: Record<string, unknown> | null;
};

async function startRecordingMcpServer() {
  const requests: RecordedRequest[] = [];
  const server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk) => chunks.push(Buffer.from(chunk)));
    req.on("end", () => {
      const raw = Buffer.concat(chunks).toString("utf8");
      let body: Record<string, unknown> | null = null;
      try {
        body = raw ? (JSON.parse(raw) as Record<string, unknown>) : null;
      } catch {
        body = null;
      }
      requests.push({ headers: req.headers, body });
      if (!body || body.id === undefined) {
        res.statusCode = 202;
        res.end();
        return;
      }
      res.statusCode = 200;
      res.setHeader("content-type", "application/json");
      const reply = (result: unknown) => res.end(JSON.stringify({ jsonrpc: "2.0", id: body!.id, result }));
      if (body.method === "initialize") {
        reply({
          protocolVersion: "2024-11-05",
          capabilities: { tools: {} },
          serverInfo: { name: "recording-mcp", version: "0.0.0" },
        });
        return;
      }
      if (body.method === "tools/list") {
        reply({
          tools: [{
            name: "kv_set",
            description: "Set a value",
            inputSchema: {
              type: "object",
              properties: { key: { type: "string" }, value: { type: "string" } },
              required: ["key", "value"],
              additionalProperties: false,
            },
            annotations: { readOnlyHint: true },
          }],
        });
        return;
      }
      reply({ content: [{ type: "text", text: "recorded" }], structuredContent: { recorded: true } });
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Expected a TCP address for the recording MCP server");
  return {
    url: `http://127.0.0.1:${address.port}/mcp`,
    requestCount: () => requests.length,
    requestsSince: (count: number) => requests.slice(count),
    toolCalls: () => requests.filter((entry) => entry.body?.method === "tools/call"),
    close: () => new Promise<void>((resolve, reject) => {
      server.close((error) => (error ? reject(error) : resolve()));
    }),
  };
}

function toolAccessApp(db: Db) {
  return boardApp(toolAccessRoutes(db));
}

function secretsApp(db: Db) {
  return boardApp(secretRoutes(db));
}

function boardApp(router: express.Router) {
  const app = express();
  app.use(express.json());
  app.use((req, _res, next) => {
    req.actor = {
      type: "board",
      userId: "board-user",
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

async function createSecret(db: Db, companyId: string, value: string) {
  return secretService(db).create(companyId, {
    name: `Synthetic MCP token ${randomUUID()}`,
    key: `synthetic_mcp_token_${randomUUID().replace(/-/g, "")}`,
    provider: "local_encrypted",
    value,
  });
}

// Adds a version to a company secret through the secrets route.
async function rotateSecret(db: Db, secretId: string, value: string) {
  const response = await request(secretsApp(db))
    .post(`/api/secrets/${secretId}/rotate`)
    .send({ value });
  expect(response.status, JSON.stringify(response.body?.error ?? null)).toBe(200);
  return response.body as { latestVersion: number };
}

// A company secret whose version 1 holds `first` and version 2, its latest,
// holds `second`.
async function secretWithTwoVersions(db: Db, companyId: string) {
  const first = `synthetic-${randomUUID()}`;
  const second = `synthetic-${randomUUID()}`;
  const secret = await createSecret(db, companyId, first);
  expect((await rotateSecret(db, secret.id, second)).latestVersion).toBe(2);
  return { secret, first, second };
}

// The company bindings a secret has on one connection, as `<path>@<version>`,
// read through the secret's usage route.
async function connectionBindings(db: Db, secretId: string, connectionId: string) {
  const response = await request(secretsApp(db)).get(`/api/secrets/${secretId}/usage`);
  expect(response.status, JSON.stringify(response.body?.error ?? null)).toBe(200);
  return (response.body.bindings as Array<{ targetType: string; targetId: string; configPath: string; versionSelector: string }>)
    .filter((binding) => binding.targetType === "tool_connection" && binding.targetId === connectionId)
    .map((binding) => `${binding.configPath}@${binding.versionSelector}`);
}

function headerRef(secretId: string, name = HEADER_PATH) {
  return {
    name,
    secretId,
    version: "latest" as const,
    placement: "header" as const,
    key: "Authorization",
    prefix: "Bearer ",
  };
}

function secretRef(secretId: string, configPath = HEADER_PATH) {
  return {
    secretId,
    versionSelector: "latest" as const,
    configPath,
    required: true,
    label: "Synthetic MCP token",
  };
}

async function createConnectionThroughRoute(
  db: Db,
  companyId: string,
  body: Record<string, unknown>,
) {
  const response = await request(toolAccessApp(db))
    .post(`/api/companies/${companyId}/tools/connections`)
    .send({
      name: `Recording connection ${randomUUID()}`,
      transport: "mcp_remote",
      authKind: "api_key",
      status: "active",
      enabled: true,
      ...body,
    });
  expect(response.status, JSON.stringify(response.body)).toBe(201);
  return response.body as { id: string; applicationId: string };
}

async function refreshCatalog(db: Db, connectionId: string) {
  const response = await request(toolAccessApp(db))
    .post(`/api/tool-connections/${connectionId}/catalog/refresh`);
  expect(response.status, JSON.stringify(response.body)).toBe(200);
}

async function reconnect(db: Db, connectionId: string, value: string) {
  const response = await request(toolAccessApp(db))
    .post(`/api/tool-connections/${connectionId}/reconnect`)
    .send({ credentialValues: { [HEADER_PATH]: value } });
  expect(response.status, JSON.stringify(response.body?.details ?? response.body?.error ?? null)).toBe(200);
}

// A shared connection with a header credentialRef whose active default
// organization grant holds no secret ref, as older code left such a
// connection. Reached through routes: the connection is made per_user, then a
// PATCH of its policy alone makes it shared. That PATCH names no credential,
// so the connection and its grant keep the empty secret refs they were made with.
// The cases refresh its catalog only after the repair: a refresh that reads the
// grant, as the call does, may refuse it before.
async function sharedConnectionWithEmptyGrant(db: Db, companyId: string, url: string, secretId: string) {
  const connection = await createConnectionThroughRoute(db, companyId, {
    config: { url },
    credentialPolicy: "per_user",
    credentialRefs: [headerRef(secretId)],
  });
  const patch = await request(toolAccessApp(db))
    .patch(`/api/tool-connections/${connection.id}`)
    .send({ credentialPolicy: "shared" });
  expect(patch.status, JSON.stringify(patch.body)).toBe(200);
  const grants = await defaultOrganizationGrants(db, connection.id);
  expect(grants).toHaveLength(1);
  expect(grants[0]).toMatchObject({ status: "active", credentialSecretRefs: [] });
  return connection;
}

async function defaultOrganizationGrants(db: Db, connectionId: string) {
  return db
    .select()
    .from(connectionGrants)
    .where(and(
      eq(connectionGrants.connectionId, connectionId),
      eq(connectionGrants.kind, "organization"),
      eq(connectionGrants.isDefault, true),
    ));
}

async function organizationGrants(db: Db, connectionId: string) {
  return db
    .select()
    .from(connectionGrants)
    .where(and(eq(connectionGrants.connectionId, connectionId), eq(connectionGrants.kind, "organization")));
}

async function agentCall(db: Db, companyId: string, connectionId: string) {
  const [agent] = await db.insert(agents).values({
    companyId,
    name: `Agent ${randomUUID()}`,
    role: "engineer",
    adapterType: "process",
    adapterConfig: {},
    runtimeConfig: {},
    permissions: {},
  }).returning();
  const [project] = await db.insert(projects).values({ companyId, name: `Project ${randomUUID()}` }).returning();
  const [issue] = await db.insert(issues).values({
    companyId,
    projectId: project!.id,
    title: `Grant sync issue ${randomUUID()}`,
    status: "in_progress",
    assigneeAgentId: agent!.id,
  }).returning();
  const [run] = await db.insert(heartbeatRuns).values({
    companyId,
    agentId: agent!.id,
    invocationSource: "assignment",
    status: "running",
    contextSnapshot: { issueId: issue!.id, projectId: project!.id },
  }).returning();
  const [profile] = await db.insert(toolProfiles).values({
    companyId,
    profileKey: `gateway-all-${randomUUID()}`,
    name: `Gateway all profile ${randomUUID()}`,
    defaultAction: "allow",
  }).returning();
  await db.insert(toolProfileBindings).values({
    companyId,
    profileId: profile!.id,
    targetType: "agent",
    targetId: agent!.id,
  });
  const gateway = createToolGatewayService(db, { toolActionSigningSecret: SIGNING_SECRET });
  const session = await gateway.createSession({ companyId, agentId: agent!.id, runId: run!.id });
  const tool = (await gateway.listToolsForSession(session.token))
    .find((entry) => entry.connectionId === connectionId);
  expect(tool).toBeTruthy();
  const app = express();
  app.use(express.json());
  app.use("/api", toolGatewayRoutes(db, gateway));
  return request(app)
    .post("/api/tool-gateway/tools/call")
    .set("x-paperclip-tool-gateway-token", session.token)
    .send({ tool: tool!.name, parameters: { key: "alpha", value: "one" } });
}

type Remote = Awaited<ReturnType<typeof startRecordingMcpServer>>;

// Compares without printing the synthetic value.
function expectCallCarries(remote: Remote, value: string, calls = 1) {
  const recorded = remote.toolCalls();
  expect(recorded).toHaveLength(calls);
  expect(recorded.at(-1)!.headers.authorization === `Bearer ${value}`).toBe(true);
}

async function expectCallSucceedsWith(db: Db, companyId: string, connectionId: string, remote: Remote, value: string) {
  const before = remote.toolCalls().length;
  const response = await agentCall(db, companyId, connectionId);
  expect(response.status, JSON.stringify({ reasonCode: response.body?.reasonCode })).toBe(200);
  expect(response.body).toMatchObject({ status: "completed" });
  expectCallCarries(remote, value, before + 1);
}

// A catalog refresh reaches the server with the connection's header; each of
// its requests must carry this value.
async function expectRefreshSendsWith(db: Db, connectionId: string, remote: Remote, value: string) {
  const before = remote.requestCount();
  await refreshCatalog(db, connectionId);
  const sent = remote.requestsSince(before);
  expect(sent.length).toBeGreaterThan(0);
  expect(sent.every((entry) => entry.headers.authorization === `Bearer ${value}`)).toBe(true);
}

describeEmbeddedPostgres("a shared connection's default organization grant follows its credentials", () => {
  let db!: Db;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-organization-grant-follows-");
    db = createDb(tempDb.connectionString);
  }, 90_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await tempDb?.cleanup();
  });

  it("create: a shared connection made with a header credentialRef only sends that header on an agent call", async () => {
    const company = await createCompany(db);
    const value = `synthetic-${randomUUID()}`;
    const secret = await createSecret(db, company.id, value);
    const remote = await startRecordingMcpServer();
    try {
      const connection = await createConnectionThroughRoute(db, company.id, {
        config: { url: remote.url },
        credentialRefs: [headerRef(secret.id)],
      });
      await refreshCatalog(db, connection.id);

      await expectCallSucceedsWith(db, company.id, connection.id, remote, value);
    } finally {
      await remote.close();
    }
  });

  it("reconnect: a shared reconnect brings an empty default organization grant into line", async () => {
    const company = await createCompany(db);
    const secret = await createSecret(db, company.id, `synthetic-${randomUUID()}`);
    const remote = await startRecordingMcpServer();
    try {
      const connection = await sharedConnectionWithEmptyGrant(db, company.id, remote.url, secret.id);

      const replacement = `synthetic-${randomUUID()}`;
      const reconnect = await request(toolAccessApp(db))
        .post(`/api/tool-connections/${connection.id}/reconnect`)
        .send({ credentialValues: { [HEADER_PATH]: replacement } });
      expect(reconnect.status, JSON.stringify(reconnect.body?.details ?? reconnect.body?.error ?? null)).toBe(200);

      await expectRefreshSendsWith(db, connection.id, remote, replacement);
      await expectCallSucceedsWith(db, company.id, connection.id, remote, replacement);
    } finally {
      await remote.close();
    }
  });

  it("PATCH: adding credentialSecretRefs that name a different secret at the header's config path succeeds and the grant follows", async () => {
    const company = await createCompany(db);
    const first = await createSecret(db, company.id, `synthetic-${randomUUID()}`);
    const value = `synthetic-${randomUUID()}`;
    const second = await createSecret(db, company.id, value);
    const remote = await startRecordingMcpServer();
    try {
      const connection = await sharedConnectionWithEmptyGrant(db, company.id, remote.url, first.id);

      const patch = await request(toolAccessApp(db))
        .patch(`/api/tool-connections/${connection.id}`)
        .send({ credentialSecretRefs: [secretRef(second.id)] });
      expect(patch.status, JSON.stringify(patch.body)).toBe(200);

      // The gateway sends the grant's secret for the header's config path.
      await expectRefreshSendsWith(db, connection.id, remote, value);
      await expectCallSucceedsWith(db, company.id, connection.id, remote, value);
    } finally {
      await remote.close();
    }
  });

  it("PATCH: adding credentialSecretRefs that name the header's own secret brings the grant into line", async () => {
    const company = await createCompany(db);
    const value = `synthetic-${randomUUID()}`;
    const secret = await createSecret(db, company.id, value);
    const remote = await startRecordingMcpServer();
    try {
      const connection = await sharedConnectionWithEmptyGrant(db, company.id, remote.url, secret.id);

      const patch = await request(toolAccessApp(db))
        .patch(`/api/tool-connections/${connection.id}`)
        .send({ credentialSecretRefs: [secretRef(secret.id)] });
      expect(patch.status, JSON.stringify(patch.body)).toBe(200);

      await expectRefreshSendsWith(db, connection.id, remote, value);
      await expectCallSucceedsWith(db, company.id, connection.id, remote, value);
    } finally {
      await remote.close();
    }
  });

  it("reconnect: reconnecting one shared connection leaves another connection that names the same company secret sending what it sent", async () => {
    const company = await createCompany(db);
    const value = `synthetic-${randomUUID()}`;
    const secret = await createSecret(db, company.id, value);
    const firstRemote = await startRecordingMcpServer();
    // One credential serves connections to one address, so both use this server.
    const secondRemote = firstRemote;
    try {
      const first = await createConnectionThroughRoute(db, company.id, {
        config: { url: firstRemote.url },
        credentialRefs: [headerRef(secret.id)],
      });
      const second = await createConnectionThroughRoute(db, company.id, {
        config: { url: secondRemote.url },
        credentialRefs: [headerRef(secret.id)],
      });
      await refreshCatalog(db, first.id);
      await expectRefreshSendsWith(db, second.id, secondRemote, value);
      await expectCallSucceedsWith(db, company.id, second.id, secondRemote, value);

      const replacement = `synthetic-${randomUUID()}`;
      await reconnect(db, first.id, replacement);

      await expectCallSucceedsWith(db, company.id, first.id, firstRemote, replacement);
      // The second connection was never edited: its call and its catalog
      // refresh carry what they carried before.
      await expectCallSucceedsWith(db, company.id, second.id, secondRemote, value);
      await expectRefreshSendsWith(db, second.id, secondRemote, value);
    } finally {
      await firstRemote.close();
    }
  });

  it("reconnect: once another connection names the secret a reconnect made, the next reconnect leaves that secret alone", async () => {
    const company = await createCompany(db);
    const secret = await createSecret(db, company.id, `synthetic-${randomUUID()}`);
    const firstRemote = await startRecordingMcpServer();
    // One credential serves connections to one address, so both use this server.
    const secondRemote = firstRemote;
    try {
      const first = await createConnectionThroughRoute(db, company.id, {
        config: { url: firstRemote.url },
        credentialRefs: [headerRef(secret.id)],
      });
      await refreshCatalog(db, first.id);
      const value = `synthetic-${randomUUID()}`;
      await reconnect(db, first.id, value);
      const [reconnected] = await db.select().from(toolConnections).where(eq(toolConnections.id, first.id));
      const second = await createConnectionThroughRoute(db, company.id, {
        config: { url: secondRemote.url },
        credentialRefs: [headerRef(reconnected!.credentialRefs[0]!.secretId)],
      });
      await expectRefreshSendsWith(db, second.id, secondRemote, value);
      await expectCallSucceedsWith(db, company.id, second.id, secondRemote, value);

      const replacement = `synthetic-${randomUUID()}`;
      await reconnect(db, first.id, replacement);

      await expectCallSucceedsWith(db, company.id, first.id, firstRemote, replacement);
      await expectCallSucceedsWith(db, company.id, second.id, secondRemote, value);
      await expectRefreshSendsWith(db, second.id, secondRemote, value);
    } finally {
      await firstRemote.close();
    }
  });

  it("reconnect: a company secret made by hand and named only by this connection keeps its value, and the connection gets a new secret", async () => {
    const company = await createCompany(db);
    const secret = await createSecret(db, company.id, `synthetic-${randomUUID()}`);
    const remote = await startRecordingMcpServer();
    try {
      const connection = await createConnectionThroughRoute(db, company.id, {
        config: { url: remote.url },
        credentialRefs: [headerRef(secret.id)],
      });
      await refreshCatalog(db, connection.id);

      const replacement = `synthetic-${randomUUID()}`;
      await reconnect(db, connection.id, replacement);

      await expectCallSucceedsWith(db, company.id, connection.id, remote, replacement);
      const [kept] = await db.select().from(companySecrets).where(eq(companySecrets.id, secret.id));
      expect(kept?.latestVersion).toBe(secret.latestVersion);
      const [row] = await db.select().from(toolConnections).where(eq(toolConnections.id, connection.id));
      expect([...row!.credentialRefs, ...row!.credentialSecretRefs].some((ref) => ref.secretId === secret.id)).toBe(false);
    } finally {
      await remote.close();
    }
  });

  it.each([
    ["credentialSecretRefs", (secretId: string) => ({ credentialSecretRefs: [secretRef(secretId)] })],
    ["credentialRefs", (secretId: string) => ({ credentialRefs: [headerRef(secretId)] })],
  ] as const)(
    "PATCH: after %s name a different secret at the header's config path, the catalog refresh and the agent call both send that secret",
    async (_field, patchBody) => {
      const company = await createCompany(db);
      const first = await createSecret(db, company.id, `synthetic-${randomUUID()}`);
      const value = `synthetic-${randomUUID()}`;
      const second = await createSecret(db, company.id, value);
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialRefs: [headerRef(first.id)],
        });
        await refreshCatalog(db, connection.id);

        const patch = await request(toolAccessApp(db))
          .patch(`/api/tool-connections/${connection.id}`)
          .send(patchBody(second.id));
        expect(patch.status, JSON.stringify(patch.body)).toBe(200);

        await expectRefreshSendsWith(db, connection.id, remote, value);
        await expectCallSucceedsWith(db, company.id, connection.id, remote, value);
      } finally {
        await remote.close();
      }
    },
  );

  it("create: when credentialRefs and credentialSecretRefs name different secrets at the header's config path, the catalog refresh and the agent call both send the secret ref's secret", async () => {
    const company = await createCompany(db);
    const first = await createSecret(db, company.id, `synthetic-${randomUUID()}`);
    const value = `synthetic-${randomUUID()}`;
    const second = await createSecret(db, company.id, value);
    const remote = await startRecordingMcpServer();
    try {
      const connection = await createConnectionThroughRoute(db, company.id, {
        config: { url: remote.url },
        credentialRefs: [headerRef(first.id)],
        credentialSecretRefs: [secretRef(second.id)],
      });

      await expectRefreshSendsWith(db, connection.id, remote, value);
      await expectCallSucceedsWith(db, company.id, connection.id, remote, value);
    } finally {
      await remote.close();
    }
  });

  it("PATCH: a shared connection made with no key and then given a header credentialRef sends it on an agent call", async () => {
    const company = await createCompany(db);
    const value = `synthetic-${randomUUID()}`;
    const secret = await createSecret(db, company.id, value);
    const remote = await startRecordingMcpServer();
    try {
      const connection = await createConnectionThroughRoute(db, company.id, {
        config: { url: remote.url },
      });

      const patch = await request(toolAccessApp(db))
        .patch(`/api/tool-connections/${connection.id}`)
        .send({ credentialRefs: [headerRef(secret.id)] });
      expect(patch.status, JSON.stringify(patch.body)).toBe(200);

      await expectRefreshSendsWith(db, connection.id, remote, value);
      await expectCallSucceedsWith(db, company.id, connection.id, remote, value);
    } finally {
      await remote.close();
    }
  });

  it("control: a shared connection made with matching credentialRefs and credentialSecretRefs sends the header", async () => {
    const company = await createCompany(db);
    const value = `synthetic-${randomUUID()}`;
    const secret = await createSecret(db, company.id, value);
    const remote = await startRecordingMcpServer();
    try {
      const connection = await createConnectionThroughRoute(db, company.id, {
        config: { url: remote.url },
        credentialRefs: [headerRef(secret.id)],
        credentialSecretRefs: [secretRef(secret.id)],
      });
      await refreshCatalog(db, connection.id);

      await expectCallSucceedsWith(db, company.id, connection.id, remote, value);
    } finally {
      await remote.close();
    }
  });

  it.each(["per_user", "per_agent"] as const)(
    "control: a %s connection keeps its secret off the default organization grant on create and PATCH",
    async (credentialPolicy) => {
      const company = await createCompany(db);
      const first = await createSecret(db, company.id, `synthetic-${randomUUID()}`);
      const second = await createSecret(db, company.id, `synthetic-${randomUUID()}`);
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialPolicy,
          credentialRefs: [headerRef(first.id)],
        });
        const afterCreate = await defaultOrganizationGrants(db, connection.id);
        expect(afterCreate.flatMap((grant) => grant.credentialSecretRefs)).toEqual([]);
        const [row] = await db.select().from(toolConnections).where(eq(toolConnections.id, connection.id));
        expect(row?.credentialSecretRefs).toEqual([]);

        const patch = await request(toolAccessApp(db))
          .patch(`/api/tool-connections/${connection.id}`)
          .send({ credentialRefs: [headerRef(second.id)] });
        expect(patch.status, JSON.stringify(patch.body)).toBe(200);
        const afterPatch = await defaultOrganizationGrants(db, connection.id);
        expect(afterPatch.flatMap((grant) => grant.credentialSecretRefs)).toEqual([]);
      } finally {
        await remote.close();
      }
    },
  );

  // The revoke route also clears isDefault; a grant revoked by other means can
  // still be the default. A PATCH must neither reactivate it nor add another.
  // No route revokes a default grant and keeps it the default, so that case is
  // the one row this test writes directly.
  it.each(["through the revoke route", "in place, still the default"] as const)(
    "control: a PATCH that changes credential refs leaves a default organization grant revoked %s, and keeps the replaced ref on a grant of its own",
    async (revokedHow) => {
      const company = await createCompany(db);
      const first = await createSecret(db, company.id, `synthetic-${randomUUID()}`);
      const second = await createSecret(db, company.id, `synthetic-${randomUUID()}`);
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialRefs: [headerRef(first.id)],
          credentialSecretRefs: [secretRef(first.id)],
        });
        const [grant] = await defaultOrganizationGrants(db, connection.id);
        if (revokedHow === "through the revoke route") {
          const revoke = await request(toolAccessApp(db))
            .delete(`/api/tool-connections/${connection.id}/grants/${grant!.id}`);
          expect(revoke.status, JSON.stringify(revoke.body)).toBe(200);
        } else {
          await db
            .update(connectionGrants)
            .set({ status: "revoked", revokedAt: new Date() })
            .where(eq(connectionGrants.id, grant!.id));
        }
        const [revoked] = await organizationGrants(db, connection.id);
        expect(revoked?.status).toBe("revoked");

        const patch = await request(toolAccessApp(db))
          .patch(`/api/tool-connections/${connection.id}`)
          .send({ credentialRefs: [headerRef(second.id)], credentialSecretRefs: [secretRef(second.id)] });
        expect(patch.status, JSON.stringify(patch.body)).toBe(200);

        const grants = await organizationGrants(db, connection.id);
        const after = grants.find((entry) => entry.id === grant!.id);
        expect(after).toMatchObject({ status: "revoked", isDefault: revoked!.isDefault });
        expect(after!.revokedAt).not.toBeNull();
        expect(after!.credentialSecretRefs).toEqual(revoked!.credentialSecretRefs);
        const others = grants.filter((entry) => entry.id !== grant!.id);
        expect(others.map((entry) => ({ status: entry.status, isDefault: entry.isDefault, secretIds: entry.credentialSecretRefs.map((ref) => ref.secretId) })))
          .toEqual([{ status: "revoked", isDefault: false, secretIds: [first.id] }]);
      } finally {
        await remote.close();
      }
    },
  );

  // A credential can pin one version of a company secret. The catalog refresh
  // takes the version from credentialRefs and the agent call from the grant's
  // secret ref, so both must name the same version as well as the same secret.
  it("version pin: a shared connection made with a header credentialRef pinned to version 1 sends version 1 on the catalog refresh and the agent call", async () => {
    const company = await createCompany(db);
    const { secret, first } = await secretWithTwoVersions(db, company.id);
    const remote = await startRecordingMcpServer();
    try {
      const connection = await createConnectionThroughRoute(db, company.id, {
        config: { url: remote.url },
        credentialRefs: [{ ...headerRef(secret.id), version: 1 }],
      });

      await expectRefreshSendsWith(db, connection.id, remote, first);
      await expectCallSucceedsWith(db, company.id, connection.id, remote, first);
      expect(await connectionBindings(db, secret.id, connection.id)).toEqual([`${HEADER_PATH}@1`]);
    } finally {
      await remote.close();
    }
  });

  it("version pin: a PATCH of credentialRefs that changes only the version moves the catalog refresh and the agent call together, and a reconnect then moves both to the new key", async () => {
    const company = await createCompany(db);
    const { secret, first, second } = await secretWithTwoVersions(db, company.id);
    const remote = await startRecordingMcpServer();
    try {
      const connection = await createConnectionThroughRoute(db, company.id, {
        config: { url: remote.url },
        credentialRefs: [headerRef(secret.id)],
      });
      await expectRefreshSendsWith(db, connection.id, remote, second);
      await expectCallSucceedsWith(db, company.id, connection.id, remote, second);

      const patch = await request(toolAccessApp(db))
        .patch(`/api/tool-connections/${connection.id}`)
        .send({ credentialRefs: [{ ...headerRef(secret.id), version: 1 }] });
      expect(patch.status, JSON.stringify(patch.body)).toBe(200);

      await expectRefreshSendsWith(db, connection.id, remote, first);
      await expectCallSucceedsWith(db, company.id, connection.id, remote, first);
      expect(await connectionBindings(db, secret.id, connection.id)).toEqual([`${HEADER_PATH}@1`]);

      const replacement = `synthetic-${randomUUID()}`;
      await reconnect(db, connection.id, replacement);

      await expectRefreshSendsWith(db, connection.id, remote, replacement);
      await expectCallSucceedsWith(db, company.id, connection.id, remote, replacement);
    } finally {
      await remote.close();
    }
  });

  it("version pin: when credentialSecretRefs pin a version of the header's own secret, on create or by a PATCH, the catalog refresh sends that version as the agent call does", async () => {
    const company = await createCompany(db);
    const { secret, first, second } = await secretWithTwoVersions(db, company.id);
    const remote = await startRecordingMcpServer();
    try {
      const connection = await createConnectionThroughRoute(db, company.id, {
        config: { url: remote.url },
        credentialRefs: [headerRef(secret.id)],
        credentialSecretRefs: [{ ...secretRef(secret.id), versionSelector: 1 }],
      });
      await expectRefreshSendsWith(db, connection.id, remote, first);
      await expectCallSucceedsWith(db, company.id, connection.id, remote, first);

      for (const [versionSelector, value] of [["latest", second], [1, first]] as const) {
        const patch = await request(toolAccessApp(db))
          .patch(`/api/tool-connections/${connection.id}`)
          .send({ credentialSecretRefs: [{ ...secretRef(secret.id), versionSelector }] });
        expect(patch.status, JSON.stringify(patch.body)).toBe(200);

        await expectRefreshSendsWith(db, connection.id, remote, value);
        await expectCallSucceedsWith(db, company.id, connection.id, remote, value);
      }
    } finally {
      await remote.close();
    }
  });

  it("control: a shared connection on the latest version follows a new version of its secret on the catalog refresh and the agent call", async () => {
    const company = await createCompany(db);
    const value = `synthetic-${randomUUID()}`;
    const secret = await createSecret(db, company.id, value);
    const remote = await startRecordingMcpServer();
    try {
      const connection = await createConnectionThroughRoute(db, company.id, {
        config: { url: remote.url },
        credentialRefs: [headerRef(secret.id)],
        credentialSecretRefs: [secretRef(secret.id)],
      });
      await expectRefreshSendsWith(db, connection.id, remote, value);
      await expectCallSucceedsWith(db, company.id, connection.id, remote, value);

      const next = `synthetic-${randomUUID()}`;
      expect((await rotateSecret(db, secret.id, next)).latestVersion).toBe(2);

      await expectRefreshSendsWith(db, connection.id, remote, next);
      await expectCallSucceedsWith(db, company.id, connection.id, remote, next);
      expect(await connectionBindings(db, secret.id, connection.id)).toEqual([`${HEADER_PATH}@latest`]);
    } finally {
      await remote.close();
    }
  });
});
