import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import express from "express";
import { and, eq, sql } from "drizzle-orm";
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

// A shared connection's credentials live in three places that must agree: the
// connection's credentialRefs (read by the catalog refresh), its
// credentialSecretRefs and the default organization grant that copies them
// (read by an agent call), and the company secret bindings. These cases drive
// the real create, PATCH, reconnect and secret routes, then refresh the catalog
// and make an agent call through the gateway route against a local MCP server
// that records the headers and the URL of every request it receives.

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

type Db = ReturnType<typeof createDb>;

const HEADER_PATH = "credentials.authorization";
const EXTRA_HEADER_PATH = "headers.x-extra-key";
const URL_PATH = "remote.url";
const BOARD_USER = "board-user";
const SIGNING_SECRET = "organization-grant-review-findings-test";

async function createCompany(db: Db) {
  return db
    .insert(companies)
    .values({
      name: `Grant review ${randomUUID()}`,
      issuePrefix: `GR${randomUUID().slice(0, 6).toUpperCase()}`,
    })
    .returning()
    .then((rows) => rows[0]!);
}

type RecordedRequest = {
  url: string;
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
      requests.push({ url: req.url ?? "", headers: req.headers, body });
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

type Remote = Awaited<ReturnType<typeof startRecordingMcpServer>>;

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

function toolAccessApp(db: Db) {
  return boardApp(toolAccessRoutes(db));
}

function secretsApp(db: Db) {
  return boardApp(secretRoutes(db));
}

function synthetic() {
  return `synthetic-${randomUUID()}`;
}

// A company secret an operator makes by hand through the secrets route.
async function createSecretThroughRoute(db: Db, companyId: string, value: string, key?: string) {
  const response = await request(secretsApp(db))
    .post(`/api/companies/${companyId}/secrets`)
    .send({
      name: `Hand made key ${randomUUID()}`,
      key: key ?? `hand_made_key_${randomUUID().replace(/-/g, "")}`,
      provider: "local_encrypted",
      value,
    });
  expect(response.status, JSON.stringify(response.body?.error ?? null)).toBe(201);
  return response.body as { id: string; key: string; latestVersion: number };
}

async function secretRow(db: Db, secretId: string) {
  const [row] = await db.select().from(companySecrets).where(eq(companySecrets.id, secretId));
  return row!;
}

// A personal secret value owned by the board user.
async function createPersonalSecret(db: Db, companyId: string, value: string) {
  const vault = secretService(db);
  const definition = await vault.createUserSecretDefinition(companyId, {
    key: `personal_mcp_key_${randomUUID().replace(/-/g, "")}`,
    name: `Personal MCP key ${randomUUID()}`,
    provider: "local_encrypted",
  }, { userId: BOARD_USER });
  return vault.createCurrentUserSecretValue(companyId, BOARD_USER, { definitionId: definition.id, value }, { userId: BOARD_USER });
}

function headerRef(secretId: string, name = HEADER_PATH, key = "Authorization", prefix: string | null = "Bearer ") {
  return { name, secretId, version: "latest" as const, placement: "header" as const, key, prefix };
}

function urlRef(secretId: string) {
  return { name: URL_PATH, secretId, version: "latest" as const, placement: "url" as const, key: "url", prefix: null };
}

function secretRef(secretId: string, configPath = HEADER_PATH) {
  return { secretId, versionSelector: "latest" as const, configPath, required: true, label: "Synthetic MCP key" };
}

async function createConnectionThroughRoute(db: Db, companyId: string, body: Record<string, unknown>) {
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
  return response.body as { id: string };
}

function patchConnection(db: Db, connectionId: string, body: Record<string, unknown>) {
  return request(toolAccessApp(db)).patch(`/api/tool-connections/${connectionId}`).send(body);
}

function reconnectRequest(db: Db, connectionId: string, credentialValues: Record<string, string>) {
  return request(toolAccessApp(db))
    .post(`/api/tool-connections/${connectionId}/reconnect`)
    .send({ credentialValues });
}

async function reconnect(db: Db, connectionId: string, credentialValues: Record<string, string>) {
  const response = await reconnectRequest(db, connectionId, credentialValues);
  expect(response.status, JSON.stringify(response.body?.details ?? response.body?.error ?? null)).toBe(200);
}

async function refreshCatalog(db: Db, connectionId: string) {
  return request(toolAccessApp(db)).post(`/api/tool-connections/${connectionId}/catalog/refresh`);
}

async function connectionRow(db: Db, connectionId: string) {
  const [row] = await db.select().from(toolConnections).where(eq(toolConnections.id, connectionId));
  return row!;
}

async function defaultOrganizationGrant(db: Db, connectionId: string) {
  const rows = await db
    .select()
    .from(connectionGrants)
    .where(and(
      eq(connectionGrants.connectionId, connectionId),
      eq(connectionGrants.kind, "organization"),
      eq(connectionGrants.isDefault, true),
    ));
  expect(rows).toHaveLength(1);
  return rows[0]!;
}

// The company bindings a secret has on one connection, as `<path>@<version>`,
// read through the secret's usage route.
async function connectionBindings(db: Db, secretId: string, connectionId: string) {
  const response = await request(secretsApp(db)).get(`/api/secrets/${secretId}/usage`);
  expect(response.status, JSON.stringify(response.body?.error ?? null)).toBe(200);
  return (response.body.bindings as Array<{ targetType: string; targetId: string; configPath: string; versionSelector: string }>)
    .filter((binding) => binding.targetType === "tool_connection" && binding.targetId === connectionId)
    .map((binding) => `${binding.configPath}@${binding.versionSelector}`)
    .sort();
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
    title: `Grant review issue ${randomUUID()}`,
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

type Expected = { authorization?: string; extra?: string; urlKey?: string };

// Compares without printing the synthetic values.
function carries(entry: RecordedRequest, expected: Expected) {
  if (expected.authorization !== undefined && entry.headers.authorization !== `Bearer ${expected.authorization}`) return false;
  if (expected.extra !== undefined && entry.headers["x-extra-key"] !== expected.extra) return false;
  if (expected.urlKey !== undefined
    && new URL(entry.url, "http://recorder.invalid").searchParams.get("api_key") !== expected.urlKey) return false;
  return true;
}

async function expectCallSucceedsWith(db: Db, companyId: string, connectionId: string, remote: Remote, expected: Expected) {
  const before = remote.toolCalls().length;
  const response = await agentCall(db, companyId, connectionId);
  expect(response.status, JSON.stringify({ reasonCode: response.body?.reasonCode })).toBe(200);
  expect(response.body).toMatchObject({ status: "completed" });
  const calls = remote.toolCalls();
  expect(calls).toHaveLength(before + 1);
  expect(carries(calls.at(-1)!, expected)).toBe(true);
}

async function expectRefreshSendsWith(db: Db, connectionId: string, remote: Remote, expected: Expected) {
  const before = remote.requestCount();
  const response = await refreshCatalog(db, connectionId);
  expect(response.status, JSON.stringify(response.body?.details ?? response.body?.error ?? null)).toBe(200);
  const sent = remote.requestsSince(before);
  expect(sent.length).toBeGreaterThan(0);
  expect(sent.every((entry) => carries(entry, expected))).toBe(true);
}

// The ids the connection, its default organization grant and its bindings name
// at each config path, compared as one value.
async function credentialState(db: Db, connectionId: string, secretIds: string[]) {
  const row = await connectionRow(db, connectionId);
  const grant = await defaultOrganizationGrant(db, connectionId);
  const bindings: Record<string, string[]> = {};
  for (const secretId of secretIds) bindings[secretId] = await connectionBindings(db, secretId, connectionId);
  return {
    credentialRefs: row.credentialRefs,
    credentialSecretRefs: row.credentialSecretRefs,
    grant: { status: grant.status, credentialSecretRefs: grant.credentialSecretRefs },
    bindings,
  };
}

describeEmbeddedPostgres("a shared connection's organization grant stays correct across reconnect, edit and removal", () => {
  let db!: Db;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  // Backends in this database waiting on a lock. The cases below hold a row
  // lock in one transaction, start requests that queue behind it, and release
  // it only once the database reports every request waiting: the lock order,
  // not a timer, decides which request writes first.
  async function lockWaiters() {
    const rows = await db.execute(sql`select count(*)::int as waiting from pg_stat_activity
      where datname = current_database() and wait_event_type = 'Lock'`);
    return Number((rows as unknown as Array<{ waiting: number }>)[0]?.waiting ?? 0);
  }

  async function untilLockWaiters(count: number) {
    const deadline = Date.now() + 30_000;
    while (await lockWaiters() < count) {
      if (Date.now() > deadline) throw new Error(`Expected ${count} requests waiting on a lock`);
      await new Promise<void>((resolve) => setImmediate(resolve));
    }
  }

  // Runs `requests` in order while the connection row is locked, each one
  // started only once every earlier one waits on a lock, then releases the lock.
  async function inLockOrder<T>(connectionId: string, requests: Array<() => PromiseLike<T>>) {
    const started: Array<Promise<T>> = [];
    await db.transaction(async (tx) => {
      await tx.select({ id: toolConnections.id }).from(toolConnections)
        .where(eq(toolConnections.id, connectionId)).for("update");
      for (const [index, start] of requests.entries()) {
        started.push(Promise.resolve(start()));
        await untilLockWaiters(index + 1);
      }
    });
    return Promise.all(started);
  }

  beforeAll(async () => {
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-organization-grant-review-");
    db = createDb(tempDb.connectionString);
  }, 90_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await tempDb?.cleanup();
  });

  describe("1: a reconnect rotates only a secret this connection made", () => {
    it("a hand-made company secret whose key starts with tool_app. keeps its value and version; the connection gets a new secret", async () => {
      const company = await createCompany(db);
      const original = synthetic();
      const secret = await createSecretThroughRoute(db, company.id, original, `tool_app.${randomUUID()}.hand_made`);
      expect(secret.key.startsWith("tool_app.")).toBe(true);
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialRefs: [headerRef(secret.id)],
        });
        await expectRefreshSendsWith(db, connection.id, remote, { authorization: original });

        const replacement = synthetic();
        await reconnect(db, connection.id, { [HEADER_PATH]: replacement });

        const kept = await secretRow(db, secret.id);
        expect(kept.latestVersion).toBe(1);
        expect(kept.status).toBe("active");
        const row = await connectionRow(db, connection.id);
        expect([...row.credentialRefs, ...row.credentialSecretRefs].some((ref) => ref.secretId === secret.id)).toBe(false);
        await expectRefreshSendsWith(db, connection.id, remote, { authorization: replacement });
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: replacement });
      } finally {
        await remote.close();
      }
    });

    it("control: a secret this connection's own reconnect made is rotated in place on the next reconnect", async () => {
      const company = await createCompany(db);
      const first = await createSecretThroughRoute(db, company.id, synthetic());
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialRefs: [headerRef(first.id)],
        });
        const made = synthetic();
        await reconnect(db, connection.id, { [HEADER_PATH]: made });
        const madeId = (await connectionRow(db, connection.id)).credentialRefs[0]!.secretId;
        expect(madeId).not.toBe(first.id);
        expect((await secretRow(db, madeId)).latestVersion).toBe(1);

        const next = synthetic();
        await reconnect(db, connection.id, { [HEADER_PATH]: next });

        const row = await connectionRow(db, connection.id);
        expect(row.credentialRefs.map((ref) => ref.secretId)).toEqual([madeId]);
        expect(row.credentialSecretRefs.map((ref) => ref.secretId)).toEqual([madeId]);
        expect((await secretRow(db, madeId)).latestVersion).toBe(2);
        expect((await secretRow(db, first.id)).latestVersion).toBe(1);
        await expectRefreshSendsWith(db, connection.id, remote, { authorization: next });
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: next });
      } finally {
        await remote.close();
      }
    });
  });

  describe("2: an edit and a reconnect that overlap", () => {
    it("a rename that read the connection before a reconnect committed leaves the reconnect's credential in place", async () => {
      const company = await createCompany(db);
      const original = synthetic();
      const secret = await createSecretThroughRoute(db, company.id, original);
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialRefs: [headerRef(secret.id)],
        });
        await expectRefreshSendsWith(db, connection.id, remote, { authorization: original });

        // The reconnect queues on the row first; the rename reads the row
        // before the reconnect writes it and queues behind the reconnect.
        const replacement = synthetic();
        const [reconnected, renamed] = await inLockOrder(connection.id, [
          () => reconnectRequest(db, connection.id, { [HEADER_PATH]: replacement }),
          () => patchConnection(db, connection.id, { name: `Renamed connection ${randomUUID()}` }),
        ]);
        expect(reconnected!.status, JSON.stringify(reconnected!.body?.error ?? null)).toBe(200);
        expect(renamed!.status, JSON.stringify(renamed!.body?.error ?? null)).toBe(200);

        const row = await connectionRow(db, connection.id);
        const current = row.credentialRefs[0]!.secretId;
        expect(current).not.toBe(secret.id);
        expect(row.credentialSecretRefs.map((ref) => ref.secretId)).toEqual([current]);
        expect((await defaultOrganizationGrant(db, connection.id)).credentialSecretRefs.map((ref) => ref.secretId)).toEqual([current]);
        expect(await connectionBindings(db, current, connection.id)).toEqual([`${HEADER_PATH}@latest`]);
        await expectRefreshSendsWith(db, connection.id, remote, { authorization: replacement });
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: replacement });
      } finally {
        await remote.close();
      }
    });

    it("control: a name-only PATCH after a reconnect leaves the grant, the binding and the connection's refs as the reconnect left them", async () => {
      const company = await createCompany(db);
      const secret = await createSecretThroughRoute(db, company.id, synthetic());
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialRefs: [headerRef(secret.id)],
        });
        const replacement = synthetic();
        await reconnect(db, connection.id, { [HEADER_PATH]: replacement });
        const current = (await connectionRow(db, connection.id)).credentialRefs[0]!.secretId;
        const before = await credentialState(db, connection.id, [secret.id, current]);

        const renamed = await patchConnection(db, connection.id, { name: `Renamed connection ${randomUUID()}` });
        expect(renamed.status, JSON.stringify(renamed.body?.error ?? null)).toBe(200);

        expect(await credentialState(db, connection.id, [secret.id, current])).toEqual(before);
        await expectRefreshSendsWith(db, connection.id, remote, { authorization: replacement });
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: replacement });
      } finally {
        await remote.close();
      }
    });

    it("two overlapping reconnects that replace different header fields keep both changes", async () => {
      const company = await createCompany(db);
      const first = await createSecretThroughRoute(db, company.id, synthetic());
      const second = await createSecretThroughRoute(db, company.id, synthetic());
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialRefs: [headerRef(first.id), headerRef(second.id, EXTRA_HEADER_PATH, "X-Extra-Key", null)],
        });

        // Both reconnects read the two fields before either writes.
        const authorization = synthetic();
        const extra = synthetic();
        const responses = await inLockOrder(connection.id, [
          () => reconnectRequest(db, connection.id, { [HEADER_PATH]: authorization }),
          () => reconnectRequest(db, connection.id, { [EXTRA_HEADER_PATH]: extra }),
        ]);
        for (const response of responses)
          expect(response.status, JSON.stringify(response.body?.details ?? response.body?.error ?? null)).toBe(200);

        await expectRefreshSendsWith(db, connection.id, remote, { authorization, extra });
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization, extra });
      } finally {
        await remote.close();
      }
    });
  });

  describe("3: two credentialSecretRefs at one config path", () => {
    it.each([
      ["credentialSecretRefs", (first: string, second: string) => ({ credentialSecretRefs: [secretRef(first), secretRef(second)] })],
      ["credentialRefs", (first: string, second: string) => ({ credentialRefs: [headerRef(first), headerRef(second)] })],
    ] as const)("a PATCH naming two %s at one config path is refused and changes nothing", async (_field, body) => {
      const company = await createCompany(db);
      const original = synthetic();
      const first = await createSecretThroughRoute(db, company.id, original);
      const second = await createSecretThroughRoute(db, company.id, synthetic());
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialRefs: [headerRef(first.id)],
        });
        await expectRefreshSendsWith(db, connection.id, remote, { authorization: original });
        const before = await credentialState(db, connection.id, [first.id, second.id]);

        const patch = await patchConnection(db, connection.id, body(first.id, second.id));
        expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBeGreaterThanOrEqual(400);
        expect(patch.status).toBeLessThan(500);

        expect(await credentialState(db, connection.id, [first.id, second.id])).toEqual(before);
        await expectRefreshSendsWith(db, connection.id, remote, { authorization: original });
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: original });
      } finally {
        await remote.close();
      }
    });
  });

  describe("4: a personal secret on a shared connection", () => {
    it("a manager's own personal ref in a credentialSecretRefs-only PATCH never reaches the organization grant", async () => {
      const company = await createCompany(db);
      const original = synthetic();
      const secret = await createSecretThroughRoute(db, company.id, original);
      const personal = await createPersonalSecret(db, company.id, synthetic());
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialRefs: [headerRef(secret.id)],
        });
        await expectRefreshSendsWith(db, connection.id, remote, { authorization: original });
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: original });

        const patch = await patchConnection(db, connection.id, { credentialSecretRefs: [secretRef(personal.id)] });
        // Refused, or accepted without the personal secret reaching the grant.
        expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBeLessThan(500);

        const grant = await defaultOrganizationGrant(db, connection.id);
        expect(grant.status).toBe("active");
        expect(grant.credentialSecretRefs.some((ref) => ref.secretId === personal.id)).toBe(false);
        expect(grant.credentialSecretRefs.map((ref) => ref.secretId)).toEqual([secret.id]);
        await expectRefreshSendsWith(db, connection.id, remote, { authorization: original });
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: original });
      } finally {
        await remote.close();
      }
    });
  });

  describe("5: a removed or renamed header takes its generated ref with it", () => {
    it("PATCH credentialRefs: [] drops the header's generated ref and binding, the secret can then be deleted, and an operator's own ref stays", async () => {
      const company = await createCompany(db);
      const secret = await createSecretThroughRoute(db, company.id, synthetic());
      const independent = await createSecretThroughRoute(db, company.id, synthetic());
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialRefs: [headerRef(secret.id)],
          credentialSecretRefs: [secretRef(independent.id, "credentials.operator")],
        });
        expect(await connectionBindings(db, secret.id, connection.id)).toEqual([`${HEADER_PATH}@latest`]);

        const patch = await patchConnection(db, connection.id, { credentialRefs: [] });
        expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBe(200);

        const row = await connectionRow(db, connection.id);
        expect(row.credentialRefs).toEqual([]);
        expect(row.credentialSecretRefs.map((ref) => `${ref.configPath}:${ref.secretId}`))
          .toEqual([`credentials.operator:${independent.id}`]);
        expect((await defaultOrganizationGrant(db, connection.id)).credentialSecretRefs.map((ref) => ref.secretId))
          .toEqual([independent.id]);
        expect(await connectionBindings(db, secret.id, connection.id)).toEqual([]);
        expect(await connectionBindings(db, independent.id, connection.id)).toEqual(["credentials.operator@latest"]);

        const removed = await request(secretsApp(db)).delete(`/api/secrets/${secret.id}`);
        expect(removed.status, JSON.stringify(removed.body?.error ?? null)).toBe(200);
      } finally {
        await remote.close();
      }
    });

    it("a header path rename drops the old path's generated ref and binding, and calls follow the new path", async () => {
      const company = await createCompany(db);
      const value = synthetic();
      const secret = await createSecretThroughRoute(db, company.id, value);
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialRefs: [headerRef(secret.id)],
        });

        const patch = await patchConnection(db, connection.id, { credentialRefs: [headerRef(secret.id, "credentials.renamed")] });
        expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBe(200);

        const row = await connectionRow(db, connection.id);
        expect(row.credentialSecretRefs.map((ref) => ref.configPath)).toEqual(["credentials.renamed"]);
        expect((await defaultOrganizationGrant(db, connection.id)).credentialSecretRefs.map((ref) => ref.configPath))
          .toEqual(["credentials.renamed"]);
        expect(await connectionBindings(db, secret.id, connection.id)).toEqual(["credentials.renamed@latest"]);
        await expectRefreshSendsWith(db, connection.id, remote, { authorization: value });
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: value });
      } finally {
        await remote.close();
      }
    });
  });

  describe("6: a key carried in the URL, and the fallback grant", () => {
    it("create, edit and reconnect: the catalog refresh and the agent call reach the server with the same URL key", async () => {
      const company = await createCompany(db);
      const remote = await startRecordingMcpServer();
      const keyedUrl = (key: string) => `${remote.url}?api_key=${key}`;
      try {
        const created = synthetic();
        const first = await createSecretThroughRoute(db, company.id, keyedUrl(created));
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialRefs: [urlRef(first.id)],
        });
        await expectRefreshSendsWith(db, connection.id, remote, { urlKey: created });
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { urlKey: created });

        const edited = synthetic();
        const second = await createSecretThroughRoute(db, company.id, keyedUrl(edited));
        const patch = await patchConnection(db, connection.id, { credentialRefs: [urlRef(second.id)] });
        expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBe(200);
        await expectRefreshSendsWith(db, connection.id, remote, { urlKey: edited });
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { urlKey: edited });

        const reconnected = synthetic();
        await reconnect(db, connection.id, { [URL_PATH]: keyedUrl(reconnected) });
        await expectRefreshSendsWith(db, connection.id, remote, { urlKey: reconnected });
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { urlKey: reconnected });
        expect((await secretRow(db, first.id)).latestVersion).toBe(1);
        expect((await secretRow(db, second.id)).latestVersion).toBe(1);
      } finally {
        await remote.close();
      }
    });

    it("per_user_with_fallback: the active fallback grant follows a reconnect that replaces a hand-made company key", async () => {
      const company = await createCompany(db);
      const original = synthetic();
      const secret = await createSecretThroughRoute(db, company.id, original);
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialPolicy: "per_user_with_fallback",
          credentialRefs: [headerRef(secret.id)],
          credentialSecretRefs: [secretRef(secret.id)],
        });
        await expectRefreshSendsWith(db, connection.id, remote, { authorization: original });
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: original });

        const replacement = synthetic();
        await reconnect(db, connection.id, { [HEADER_PATH]: replacement });

        expect((await secretRow(db, secret.id)).latestVersion).toBe(1);
        const current = (await connectionRow(db, connection.id)).credentialSecretRefs[0]!.secretId;
        expect(current).not.toBe(secret.id);
        expect((await defaultOrganizationGrant(db, connection.id)).credentialSecretRefs.map((ref) => ref.secretId)).toEqual([current]);
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: replacement });
      } finally {
        await remote.close();
      }
    });
  });

  // Every grant of a connection, as one comparable value.
  async function allGrants(connectionId: string) {
    const rows = await db.select().from(connectionGrants).where(eq(connectionGrants.connectionId, connectionId));
    return rows
      .map((grant) => ({ id: grant.id, kind: grant.kind, status: grant.status, isDefault: grant.isDefault, credentialSecretRefs: grant.credentialSecretRefs }))
      .sort((left, right) => left.id.localeCompare(right.id));
  }

  // The connection's refs, every grant and the bindings of the named secrets.
  async function wholeState(connectionId: string, secretIds: string[]) {
    const row = await connectionRow(db, connectionId);
    const bindings: Record<string, string[]> = {};
    for (const secretId of secretIds) bindings[secretId] = await connectionBindings(db, secretId, connectionId);
    return {
      credentialRefs: row.credentialRefs,
      credentialSecretRefs: row.credentialSecretRefs,
      grants: await allGrants(connectionId),
      bindings,
    };
  }

  // A per_user_with_fallback connection with two header credentials, each a
  // company secret, and an active default organization grant holding both.
  async function fallbackConnectionWithTwoHeaders(companyId: string, url: string) {
    const authorization = synthetic();
    const extra = synthetic();
    const first = await createSecretThroughRoute(db, companyId, authorization);
    const second = await createSecretThroughRoute(db, companyId, extra);
    const connection = await createConnectionThroughRoute(db, companyId, {
      config: { url },
      credentialPolicy: "per_user_with_fallback",
      credentialRefs: [headerRef(first.id), headerRef(second.id, EXTRA_HEADER_PATH, "X-Extra-Key", null)],
      credentialSecretRefs: [secretRef(first.id), secretRef(second.id, EXTRA_HEADER_PATH)],
    });
    const grant = await defaultOrganizationGrant(db, connection.id);
    expect(grant.status).toBe("active");
    expect(grant.credentialSecretRefs.map((ref) => `${ref.configPath}:${ref.secretId}`).sort())
      .toEqual([`${EXTRA_HEADER_PATH}:${second.id}`, `${HEADER_PATH}:${first.id}`].sort());
    return { connection, first, second, values: { authorization, extra } };
  }

  async function companyScopedIds(secretIds: string[]) {
    const rows = await Promise.all(secretIds.map((secretId) => secretRow(db, secretId)));
    return rows.filter((row) => row?.scope === "company").map((row) => row!.id);
  }

  describe("7: a partial reconnect and a fallback edit keep the fallback grant whole", () => {
    it("(a) per_user_with_fallback: after an edit that leaves the second header's secret ref missing, a reconnect of the first header keeps the second company ref on the fallback grant", async () => {
      const company = await createCompany(db);
      const remote = await startRecordingMcpServer();
      try {
        const { connection, first, second, values } = await fallbackConnectionWithTwoHeaders(company.id, remote.url);
        await expectRefreshSendsWith(db, connection.id, remote, values);
        await expectCallSucceedsWith(db, company.id, connection.id, remote, values);

        const edit = await patchConnection(db, connection.id, { credentialSecretRefs: [secretRef(first.id)] });
        expect(edit.status, JSON.stringify(edit.body?.error ?? null)).toBeLessThan(500);

        const replacement = synthetic();
        const reconnected = await reconnectRequest(db, connection.id, { [HEADER_PATH]: replacement });

        const grant = await defaultOrganizationGrant(db, connection.id);
        expect(grant.status).toBe("active");
        expect(grant.credentialSecretRefs.filter((ref) => ref.configPath === EXTRA_HEADER_PATH).map((ref) => ref.secretId))
          .toEqual([second.id]);
        expect(reconnected.status, JSON.stringify(reconnected.body?.details ?? reconnected.body?.error ?? null)).toBe(200);
        await expectRefreshSendsWith(db, connection.id, remote, { authorization: replacement, extra: values.extra });
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: replacement, extra: values.extra });
      } finally {
        await remote.close();
      }
    });

    it("(b) per_user_with_fallback: with a personal secret named at the second path, the organization grant never names it, and a refusal changes nothing", async () => {
      const company = await createCompany(db);
      const remote = await startRecordingMcpServer();
      try {
        const { connection, first, second, values } = await fallbackConnectionWithTwoHeaders(company.id, remote.url);
        const personal = await createPersonalSecret(db, company.id, synthetic());
        // The usage route reads company secrets; the personal one has no company binding.
        const tracked = [first.id, second.id];
        const beforeEdit = await wholeState(connection.id, tracked);

        const edit = await patchConnection(db, connection.id, {
          credentialSecretRefs: [secretRef(first.id), secretRef(personal.id, EXTRA_HEADER_PATH)],
        });
        expect(edit.status, JSON.stringify(edit.body?.error ?? null)).toBeLessThan(500);
        if (edit.status >= 400) expect(await wholeState(connection.id, tracked)).toEqual(beforeEdit);
        expect((await defaultOrganizationGrant(db, connection.id)).credentialSecretRefs.some((ref) => ref.secretId === personal.id))
          .toBe(false);

        const beforeReconnect = await wholeState(connection.id, tracked);
        const replacement = synthetic();
        const reconnected = await reconnectRequest(db, connection.id, { [HEADER_PATH]: replacement });
        expect(reconnected.status, JSON.stringify(reconnected.body?.error ?? null)).toBeLessThan(500);

        const grant = await defaultOrganizationGrant(db, connection.id);
        expect(grant.credentialSecretRefs.some((ref) => ref.secretId === personal.id)).toBe(false);
        const grantIds = grant.credentialSecretRefs.map((ref) => ref.secretId);
        expect(await companyScopedIds(grantIds)).toEqual(grantIds);
        if (reconnected.status >= 400) {
          expect(await wholeState(connection.id, tracked)).toEqual(beforeReconnect);
        } else {
          await expectRefreshSendsWith(db, connection.id, remote, { authorization: replacement, extra: values.extra });
          await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: replacement, extra: values.extra });
        }
      } finally {
        await remote.close();
      }
    });
  });

  describe("8: aliases of one config path or one header", () => {
    // The readers match a grant's secret ref to a header credentialRef by the
    // ref's own name or by its config path, so `authorization` and
    // `credentials.authorization` both name the header credentialRef called
    // `authorization`.
    it.each([
      ["a bare and a qualified credentialSecretRefs path", (first: string, second: string) => ({
        credentialSecretRefs: [secretRef(second, "authorization"), secretRef(first, HEADER_PATH)],
      })],
      ["two header credentialRefs that set one header name", (first: string, second: string) => ({
        credentialRefs: [headerRef(first, "authorization"), headerRef(second, "headers.authorization", "authorization", "Bearer ")],
      })],
    ] as const)("(c) a PATCH naming %s is refused and changes nothing", async (_form, body) => {
      const company = await createCompany(db);
      const original = synthetic();
      const first = await createSecretThroughRoute(db, company.id, original);
      const second = await createSecretThroughRoute(db, company.id, synthetic());
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialRefs: [headerRef(first.id, "authorization")],
        });
        await expectRefreshSendsWith(db, connection.id, remote, { authorization: original });
        const before = await wholeState(connection.id, [first.id, second.id]);

        const patch = await patchConnection(db, connection.id, body(first.id, second.id));
        expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBe(400);

        expect(await wholeState(connection.id, [first.id, second.id])).toEqual(before);
        await expectRefreshSendsWith(db, connection.id, remote, { authorization: original });
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: original });
      } finally {
        await remote.close();
      }
    });

    it("(c) guard: one bare credentialSecretRefs path for the header credentialRef called authorization moves the catalog refresh and the agent call together", async () => {
      const company = await createCompany(db);
      const first = await createSecretThroughRoute(db, company.id, synthetic());
      const edited = synthetic();
      const second = await createSecretThroughRoute(db, company.id, edited);
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialRefs: [headerRef(first.id, "authorization")],
        });

        const patch = await patchConnection(db, connection.id, { credentialSecretRefs: [secretRef(second.id, "authorization")] });
        expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBe(200);

        await expectRefreshSendsWith(db, connection.id, remote, { authorization: edited });
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: edited });
      } finally {
        await remote.close();
      }
    });
  });

  describe("9: a refusal names no path from the request", () => {
    it("(d) the 400 for two refs at one path and the 422 for a personal secret leave a marker in the path out of the whole body", async () => {
      const company = await createCompany(db);
      const first = await createSecretThroughRoute(db, company.id, synthetic());
      const second = await createSecretThroughRoute(db, company.id, synthetic());
      const personal = await createPersonalSecret(db, company.id, synthetic());
      const marker = `marker${randomUUID().replace(/-/g, "")}`;
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialRefs: [headerRef(first.id)],
        });

        const duplicate = await patchConnection(db, connection.id, {
          credentialSecretRefs: [secretRef(first.id, `credentials.${marker}`), secretRef(second.id, `credentials.${marker}`)],
        });
        expect(duplicate.status).toBe(400);
        expect(JSON.stringify(duplicate.body).includes(marker)).toBe(false);
        expect(duplicate.text.includes(marker)).toBe(false);

        const notCompany = await patchConnection(db, connection.id, {
          credentialSecretRefs: [secretRef(personal.id, `credentials.${marker}`)],
        });
        expect(notCompany.status).toBe(422);
        expect(JSON.stringify(notCompany.body).includes(marker)).toBe(false);
        expect(notCompany.text.includes(marker)).toBe(false);
      } finally {
        await remote.close();
      }
    });
  });

  describe("10: a fallback edit that replaces a header's secret", () => {
    it.each([
      ["credentialSecretRefs", (replacement: string, second: string) => ({
        credentialSecretRefs: [secretRef(replacement), secretRef(second, EXTRA_HEADER_PATH)],
      })],
      ["credentialRefs", (replacement: string, second: string) => ({
        credentialRefs: [headerRef(replacement), headerRef(second, EXTRA_HEADER_PATH, "X-Extra-Key", null)],
      })],
    ] as const)("(e) per_user_with_fallback: a %s edit moves the fallback grant at that path and keeps the other path, or is refused and changes nothing", async (_field, body) => {
      const company = await createCompany(db);
      const remote = await startRecordingMcpServer();
      try {
        const { connection, first, second, values } = await fallbackConnectionWithTwoHeaders(company.id, remote.url);
        const edited = synthetic();
        const replacement = await createSecretThroughRoute(db, company.id, edited);
        const tracked = [first.id, second.id, replacement.id];
        const before = await wholeState(connection.id, tracked);

        const patch = await patchConnection(db, connection.id, body(replacement.id, second.id));
        expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBeLessThan(500);

        if (patch.status >= 400) {
          expect(await wholeState(connection.id, tracked)).toEqual(before);
          await expectRefreshSendsWith(db, connection.id, remote, values);
          await expectCallSucceedsWith(db, company.id, connection.id, remote, values);
          return;
        }
        const grant = await defaultOrganizationGrant(db, connection.id);
        expect(grant.status).toBe("active");
        expect(grant.credentialSecretRefs.map((ref) => `${ref.configPath}:${ref.secretId}`).sort())
          .toEqual([`${EXTRA_HEADER_PATH}:${second.id}`, `${HEADER_PATH}:${replacement.id}`].sort());
        await expectRefreshSendsWith(db, connection.id, remote, { authorization: edited, extra: values.extra });
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: edited, extra: values.extra });
      } finally {
        await remote.close();
      }
    });
  });

  describe("11: removing a connection deletes only a secret it made", () => {
    it("(f) a hand-made company secret whose key starts with tool_app. keeps its value and version after the connection that names it is removed", async () => {
      const company = await createCompany(db);
      const value = synthetic();
      const secret = await createSecretThroughRoute(db, company.id, value, `tool_app.${randomUUID()}.hand_made`);
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialRefs: [headerRef(secret.id)],
        });
        await expectRefreshSendsWith(db, connection.id, remote, { authorization: value });
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: value });

        const removed = await request(toolAccessApp(db)).delete(`/api/tool-connections/${connection.id}`);
        expect(removed.status, JSON.stringify(removed.body?.error ?? null)).toBe(200);

        const kept = await db.select().from(companySecrets).where(eq(companySecrets.id, secret.id));
        expect(kept).toHaveLength(1);
        expect(kept[0]!.status).toBe("active");
        expect(kept[0]!.latestVersion).toBe(1);
        expect(await secretService(db).resolveSecretValue(company.id, secret.id, "latest") === value).toBe(true);
      } finally {
        await remote.close();
      }
    });

    it("(f) control: a secret this connection's own reconnect made, named by nothing else, is removed with the connection", async () => {
      const company = await createCompany(db);
      const first = await createSecretThroughRoute(db, company.id, synthetic());
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialRefs: [headerRef(first.id)],
        });
        await reconnect(db, connection.id, { [HEADER_PATH]: synthetic() });
        const row = await connectionRow(db, connection.id);
        const made = row.credentialRefs[0]!.secretId;
        expect(made).not.toBe(first.id);
        expect(row.credentialSecretRefs.find((ref) => ref.secretId === made)?.madeByConnection).toBe(true);

        const removed = await request(toolAccessApp(db)).delete(`/api/tool-connections/${connection.id}`);
        expect(removed.status, JSON.stringify(removed.body?.error ?? null)).toBe(200);

        expect(await db.select().from(companySecrets).where(eq(companySecrets.id, made))).toEqual([]);
        expect(await db.select().from(companySecrets).where(eq(companySecrets.id, first.id))).toHaveLength(1);
      } finally {
        await remote.close();
      }
    });
  });

  describe("12: a reconnect that read the connection before an edit moved its header", () => {
    it("(g) writes no ref, grant entry or binding at the old path, and the catalog refresh and the agent call agree", async () => {
      const company = await createCompany(db);
      const original = synthetic();
      const secret = await createSecretThroughRoute(db, company.id, original);
      const movedPath = "credentials.moved";
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialRefs: [headerRef(secret.id)],
        });
        await expectRefreshSendsWith(db, connection.id, remote, { authorization: original });

        // The edit queues on the row first; the reconnect reads the row before
        // the edit writes it and queues behind the edit.
        const replacement = synthetic();
        const [moved, reconnected] = await inLockOrder(connection.id, [
          () => patchConnection(db, connection.id, { credentialRefs: [headerRef(secret.id, movedPath)] }),
          () => reconnectRequest(db, connection.id, { [HEADER_PATH]: replacement }),
        ]);
        expect(moved!.status, JSON.stringify(moved!.body?.error ?? null)).toBe(200);
        expect(reconnected!.status, JSON.stringify(reconnected!.body?.error ?? null)).toBeLessThan(500);

        const row = await connectionRow(db, connection.id);
        expect(row.credentialRefs.some((ref) => ref.name === HEADER_PATH || ref.name === "authorization")).toBe(false);
        expect(row.credentialSecretRefs.some((ref) => ref.configPath === HEADER_PATH)).toBe(false);
        const grant = await defaultOrganizationGrant(db, connection.id);
        expect(grant.credentialSecretRefs.some((ref) => ref.configPath === HEADER_PATH)).toBe(false);
        const named = [...new Set([secret.id, ...row.credentialRefs.map((ref) => ref.secretId), ...row.credentialSecretRefs.map((ref) => ref.secretId)])];
        for (const secretId of named)
          expect((await connectionBindings(db, secretId, connection.id)).some((binding) => binding.startsWith(`${HEADER_PATH}@`))).toBe(false);

        const expected = { authorization: reconnected!.status === 200 ? replacement : original };
        await expectRefreshSendsWith(db, connection.id, remote, expected);
        await expectCallSucceedsWith(db, company.id, connection.id, remote, expected);
      } finally {
        await remote.close();
      }
    });
  });
});
