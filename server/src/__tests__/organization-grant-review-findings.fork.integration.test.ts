import { createHash, randomUUID } from "node:crypto";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import path from "node:path";
import { isDeepStrictEqual } from "node:util";
import express from "express";
import { and, eq, inArray, ne, sql } from "drizzle-orm";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  companies,
  companyMemberships,
  companySecretBindings,
  companySecretProposals,
  companySecrets,
  companySecretVersions,
  connectionGrants,
  createDb,
  heartbeatRuns,
  issues,
  managedAgentProfiles,
  plugins,
  projects,
  routines,
  routineTriggers,
  toolConnectionAppSyncs,
  toolConnectionInstalls,
  toolConnections,
  toolProfileBindings,
  toolProfileEntries,
  toolProfiles,
} from "@paperclipai/db";
import { pluginAppSlug, pluginManifestV1Schema, type PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { errorHandler } from "../middleware/index.js";
import { accessRoutes } from "../routes/access.js";
import { environmentRoutes } from "../routes/environments.js";
import { secretRoutes } from "../routes/secrets.js";
import { toolAccessRoutes } from "../routes/tool-access.js";
import { toolGatewayRoutes } from "../routes/tool-gateway.js";
import { createToolGatewayService } from "../services/tool-gateway.js";
import { setPluginConnectorWorkers } from "../services/plugin-connector-runtime.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.js";
import { secretService } from "../services/secrets.js";
import { toolAccessService } from "../services/tool-access.js";
import { backfillLegacyToolOAuthTokens } from "../services/tool-oauth-legacy-backfill.js";
import { instanceSettingsService } from "../services/instance-settings.js";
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

async function startRecordingMcpServer(accepts: (headers: Record<string, unknown>, method: unknown) => boolean | Promise<boolean> = () => true, tool = "kv_set") {
  const requests: RecordedRequest[] = [];
  const server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk) => chunks.push(Buffer.from(chunk)));
    req.on("end", async () => {
      const raw = Buffer.concat(chunks).toString("utf8");
      let body: Record<string, unknown> | null = null;
      try {
        body = raw ? (JSON.parse(raw) as Record<string, unknown>) : null;
      } catch {
        body = null;
      }
      requests.push({ url: req.url ?? "", headers: req.headers, body });
      if (!(await accepts(req.headers, body?.method))) {
        res.statusCode = 401;
        res.end();
        return;
      }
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
            name: tool,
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

// A local server that gives every request one answer, and shows its headers to `received` first.
async function startAnsweringServer(status: number, body: string, received: (headers: RecordedRequest["headers"]) => void = () => {}) {
  let requests = 0;
  const server = createServer((req, res) => {
    requests += 1;
    received(req.headers);
    req.resume();
    req.on("end", () => {
      res.writeHead(status, { "content-type": "application/json" });
      res.end(body);
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Expected a TCP address for the answering server");
  return {
    url: `http://127.0.0.1:${address.port}/`,
    requestCount: () => requests,
    close: () => new Promise<void>((resolve, reject) => {
      server.closeAllConnections();
      server.close((error) => (error ? reject(error) : resolve()));
    }),
  };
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

// An operator can give a company secret any key, one in setup's own
// `tool_app.` namespace included. A connection takes up no unused secret with
// such a key, so these cases name the secret first and change its key after.
async function giveConnectionStyleKey(db: Db, secretId: string, ending: string) {
  const key = `tool_app.${randomUUID()}.${ending}`;
  const response = await request(secretsApp(db)).patch(`/api/secrets/${secretId}`).send({ key });
  expect(response.status, JSON.stringify(response.body?.error ?? null)).toBe(200);
  expect(response.body.key).toBe(key);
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
  return (await prepareAgentCall(db, companyId, connectionId))();
}

// An agent's session that can call the connection's tool: each call of the
// returned function is one agent call through the gateway route. The gateway
// reads through `gatewayDb`. `caller` names the agent, and the person its run
// acts for; without it, a new agent acts for nobody. The call takes the
// connection's first tool, or the one `caller` names.
async function prepareAgentCall(
  db: Db, companyId: string, connectionId: string, gatewayDb: Db = db,
  caller: {
    agent?: { id: string }; responsibleUserId?: string | null; tool?: string;
    gatewayOptions?: Omit<NonNullable<Parameters<typeof createToolGatewayService>[1]>, "toolActionSigningSecret">;
  } = {},
) {
  const [agent] = caller.agent ? [caller.agent] : await db.insert(agents).values({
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
    responsibleUserId: caller.responsibleUserId ?? null,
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
  const gateway = createToolGatewayService(gatewayDb, { ...caller.gatewayOptions, toolActionSigningSecret: SIGNING_SECRET });
  const session = await gateway.createSession({ companyId, agentId: agent!.id, runId: run!.id });
  const tool = (await gateway.listToolsForSession(session.token))
    .find((entry) => entry.connectionId === connectionId && (!caller.tool || entry.name.endsWith(caller.tool)));
  expect(tool).toBeTruthy();
  const app = express();
  app.use(express.json());
  app.use("/api", toolGatewayRoutes(db, gateway));
  return (parameters: Record<string, unknown> = { key: "alpha", value: "one" }) => request(app)
    .post("/api/tool-gateway/tools/call")
    .set("x-paperclip-tool-gateway-token", session.token)
    .send({ tool: tool!.name, parameters });
}

// What commits while one request is between its reads: `between` runs once,
// when the request has its own copy of the connection and is about to read a
// grant or a secret, after `reads` such reads if that is set. An edit may read
// neither, so for one its write counts too. A check reads its connection and
// grant together, between two looks at their last writes (`together`): nothing
// runs in there, for the listing after a sign-in it runs before the first look.
type Gap = { reader: "agent call" | "check" | "edit" | "listing"; copied: boolean; together?: boolean; reads?: number; between: (() => Promise<void>) | null };

// A handle on the same database that runs `gap.between` there. Every read
// still goes to the database; outside a transaction it starts when awaited.
function readingAcross(db: Db, gap: Gap): Db {
  const whenAwaited = (query: any, before: () => Promise<void>): any => new Proxy(query, {
    get(target, property) {
      if (property === "then") return (resolve: any, reject: any) => before().then(() => target).then(resolve, reject);
      const value = target[property];
      return typeof value === "function" ? (...args: unknown[]) => whenAwaited(value.apply(target, args), before) : value;
    },
  });
  const overtake = async () => {
    if (!gap.copied || !gap.between) return;
    if (gap.reads) {
      gap.reads -= 1;
      return;
    }
    const run = gap.between;
    gap.between = null;
    await run();
  };
  const beforeReading = (table: unknown, fields?: Record<string, unknown>) => async () => {
    if (fields && "lastWrites" in fields) {
      if (!gap.together && (gap.reader === "edit" || gap.reader === "listing")) await overtake();
      if (gap.together) gap.copied = true;
      gap.together = !gap.together;
      return;
    }
    if (gap.together) return;
    const wholeConnection = gap.reader === "agent call"
      ? Boolean(fields && "connection" in fields && "sourceTemplateKey" in fields)
      : table === toolConnections && !fields;
    if (wholeConnection) gap.copied = true;
    else if (gap.reader !== "listing" && (table === connectionGrants || table === companySecrets)) await overtake();
  };
  return new Proxy(db as any, {
    get(target, property) {
      if (property === "select") {
        return (fields?: Record<string, unknown>) => {
          const builder = target.select(fields);
          return { from: (table: unknown) => whenAwaited(builder.from(table), beforeReading(table, fields)) };
        };
      }
      if (property === "transaction") {
        // The gateway reads the connection for an agent call in a transaction that only reads.
        return async (run: unknown, config?: { accessMode?: string }) => {
          if (gap.reader === "edit") await overtake();
          const result = await target.transaction(run, config);
          if (config?.accessMode === "read only") gap.copied = true;
          return result;
        };
      }
      const value = target[property];
      return typeof value === "function" ? value.bind(target) : value;
    },
  }) as Db;
}

// A handle on the same database that runs `before` ahead of each read of whole
// rows, also between the two reads that a check makes together.
function beforeWholeReads(db: Db, before: (table: unknown) => Promise<void>): Db {
  return new Proxy(db as any, {
    get(target, property) {
      const value = target[property];
      if (property !== "select") return typeof value === "function" ? value.bind(target) : value;
      return (fields?: Record<string, unknown>) => ({ from: (table: unknown) => {
        const query = target.select(fields).from(table);
        if (fields) return query;
        const where = query.where.bind(query);
        query.where = (condition: unknown) => {
          const read = where(condition);
          const then = read.then.bind(read);
          read.then = (resolve: any, reject: any) => before(table).then(() => new Promise(then)).then(resolve, reject);
          return read;
        };
        return query;
      } });
    },
  }) as Db;
}

// The path at which a sign-in keeps its access token. A reader finds a key there
// on the grant, with no header on the connection to ask for it.
const TOKEN_PATH = "oauth.access_token";

// The edit that gives a connection another address together with its first key,
// as its header or at the token path. A connection moves only while it has
// never had a key: one it had is still counted after it is taken off.
function moveWithFirstKey(url: string, secretId: string, at: "header" | "token" = "header") {
  return at === "header"
    ? { config: { url }, credentialRefs: [headerRef(secretId)], credentialSecretRefs: [secretRef(secretId)] }
    : { config: { url }, credentialSecretRefs: [secretRef(secretId, TOKEN_PATH)] };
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

  // Runs a check as another server process would: on a database handle of its
  // own. Each handle remembers application rows for a while, so only a fresh
  // one reads `tool_applications`, and so waits on a lock held there.
  async function onAnotherServer<T>(run: (server: Db) => PromiseLike<T>): Promise<T> {
    const server = createDb(tempDb!.connectionString);
    try {
      return await run(server);
    } finally {
      await server.$client.end({ timeout: 1 });
    }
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
      const secret = await createSecretThroughRoute(db, company.id, original);
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialRefs: [headerRef(secret.id)],
        });
        await giveConnectionStyleKey(db, secret.id, "hand_made");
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

  // Removing a connection goes by a secret's key and by who else uses it: it
  // deletes the secrets in the namespace connection setup writes that nothing
  // else names, and keeps every other one.
  describe("11: removing a connection deletes the secrets of connection setup that nothing else uses", () => {
    it("(f) a company secret with a key in that namespace is deleted with the connection that names it, and one with a key of its own that an edit then replaced keeps its value and version", async () => {
      const company = await createCompany(db);
      const value = synthetic(), ordinaryValue = synthetic();
      const ordinary = await createSecretThroughRoute(db, company.id, ordinaryValue);
      const secret = await createSecretThroughRoute(db, company.id, value);
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialRefs: [headerRef(ordinary.id)],
        });
        expect((await patchConnection(db, connection.id, { credentialRefs: [headerRef(secret.id)] })).status).toBe(200);
        await giveConnectionStyleKey(db, secret.id, "hand_made");
        await expectRefreshSendsWith(db, connection.id, remote, { authorization: value });
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: value });

        const removed = await removeThroughRoute(connection.id);

        expect(await db.select().from(companySecrets).where(eq(companySecrets.id, secret.id))).toEqual([]);
        await expectSecretKept(company.id, ordinary.id, ordinaryValue);
        expect(removed.removal).toMatchObject({ secretsRevoked: 1, secretsRetainedShared: 1 });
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

  // A secret ref at an OAuth path, the way an edit can write one.
  function oauthClientSecretRef(secretId: string) {
    return { secretId, versionSelector: "latest" as const, configPath: "oauth.client_secret", required: false, label: "OAuth client secret" };
  }

  async function rotateThroughRoute(secretId: string, value: string) {
    const response = await request(secretsApp(db)).post(`/api/secrets/${secretId}/rotate`).send({ value });
    expect(response.status, JSON.stringify(response.body?.error ?? null)).toBe(200);
  }

  async function removeThroughRoute(connectionId: string) {
    const removed = await request(toolAccessApp(db)).delete(`/api/tool-connections/${connectionId}`);
    expect(removed.status, JSON.stringify(removed.body?.error ?? null)).toBe(200);
    return removed.body as { removal: { secretsRevoked: number; secretsRetainedShared: number } };
  }

  async function expectSecretKept(companyId: string, secretId: string, value: string, version = 1) {
    const kept = await db.select().from(companySecrets).where(eq(companySecrets.id, secretId));
    expect(kept).toHaveLength(1);
    expect(kept[0]!.status).toBe("active");
    expect(kept[0]!.latestVersion).toBe(version);
    expect(await secretService(db).resolveSecretValue(companyId, secretId, "latest") === value).toBe(true);
  }

  // What the health check sent: the route answers, and every request it made
  // reached the server with the expected credential.
  async function expectHealthSendsWith(connectionId: string, remote: Pick<Remote, "requestCount" | "requestsSince">, expected: Expected) {
    const before = remote.requestCount();
    const response = await request(toolAccessApp(db)).post(`/api/tool-connections/${connectionId}/health-check`).send({});
    expect(response.status, JSON.stringify(response.body?.details ?? response.body?.error ?? null)).toBe(200);
    const sent = remote.requestsSince(before);
    expect(sent.length).toBeGreaterThan(0);
    expect(sent.every((entry) => carries(entry, expected))).toBe(true);
  }

  // A shared connection whose header credential is a secret its own
  // reconnect made, with the value that secret holds.
  async function sharedConnectionWithMadeSecret(companyId: string, url: string, extra?: string) {
    const first = await createSecretThroughRoute(db, companyId, synthetic());
    const connection = await createConnectionThroughRoute(db, companyId, {
      config: { url },
      credentialRefs: extra
        ? [headerRef(first.id), headerRef(extra, EXTRA_HEADER_PATH, "X-Extra-Key", null)]
        : [headerRef(first.id)],
    });
    const made = synthetic();
    await reconnect(db, connection.id, { [HEADER_PATH]: made });
    const row = await connectionRow(db, connection.id);
    const madeId = row.credentialSecretRefs.find((ref) => ref.configPath === HEADER_PATH)!.secretId;
    expect(madeId).not.toBe(first.id);
    expect(row.credentialSecretRefs.find((ref) => ref.secretId === madeId)?.madeByConnection).toBe(true);
    return { connection, first, madeId, made };
  }

  // Another company's row that names a secret id directly, without a binding.
  async function nameSecretInCompany(kind: string, companyId: string, secretId: string) {
    if (kind === "managed agent profile") {
      await db.insert(managedAgentProfiles).values({ companyId, profileKey: `other-${randomUUID()}`, displayName: "Other",
        anthropicAgentId: "fixture", agentVersion: "1", environmentId: "fixture", apiKeySecretId: secretId });
      return;
    }
    if (kind === "routine trigger") {
      const [routine] = await db.insert(routines).values({ companyId, title: `Other ${randomUUID()}` }).returning();
      await db.insert(routineTriggers).values({ companyId, routineId: routine!.id, kind: "webhook", secretId });
      return;
    }
    const [agent] = await db.insert(agents).values({
      companyId, name: `Agent ${randomUUID()}`, role: "engineer", adapterType: "process",
      adapterConfig: {}, runtimeConfig: {}, permissions: {},
    }).returning();
    const [run] = await db.insert(heartbeatRuns).values({
      companyId, agentId: agent!.id, invocationSource: "assignment", status: "running", contextSnapshot: {},
    }).returning();
    await db.insert(companySecretProposals).values({
      companyId, kind: "binding", justification: "Synthetic", secretId, targetType: "agent", targetId: agent!.id,
      configPath: "env.SYNTHETIC_KEY", proposedByAgentId: agent!.id, originRunId: run!.id,
      expiresAt: new Date(Date.now() + 3_600_000),
    });
  }

  describe("13: removal goes by a secret's key, at any path and whatever mark a request sends", () => {
    it("(h) an edit that replaces the secret at oauth.client_secret, then Remove: the new one, with a key of connection setup, is deleted, and the replaced one, with a key of its own, is kept", async () => {
      const company = await createCompany(db);
      const first = await createSecretThroughRoute(db, company.id, synthetic());
      const clientValue = synthetic();
      const client = await createSecretThroughRoute(db, company.id, clientValue);
      const handMade = await createSecretThroughRoute(db, company.id, synthetic());
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialRefs: [headerRef(first.id)],
          credentialSecretRefs: [secretRef(first.id), oauthClientSecretRef(client.id)],
        });
        const patch = await patchConnection(db, connection.id, {
          credentialSecretRefs: [secretRef(first.id), oauthClientSecretRef(handMade.id)],
        });
        expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBe(200);
        await giveConnectionStyleKey(db, handMade.id, "hand_made");

        await removeThroughRoute(connection.id);

        expect(await db.select().from(companySecrets).where(eq(companySecrets.id, handMade.id))).toEqual([]);
        await expectSecretKept(company.id, client.id, clientValue);
      } finally {
        await remote.close();
      }
    });

    it.each(["create", "edit", "installation"] as const)("(h) a madeByConnection mark sent on the %s route is not stored, and removal deletes the secret by its key", async (route) => {
      const company = await createCompany(db);
      const first = await createSecretThroughRoute(db, company.id, synthetic());
      const handMade = await createSecretThroughRoute(db, company.id, synthetic());
      const marked = { ...secretRef(handMade.id), madeByConnection: true };
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          ...(route === "create"
            ? { credentialRefs: [headerRef(handMade.id)], credentialSecretRefs: [marked] }
            : { credentialRefs: [headerRef(first.id)] }),
        });
        if (route === "edit") {
          const patch = await patchConnection(db, connection.id, { credentialRefs: [headerRef(handMade.id)], credentialSecretRefs: [marked] });
          expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBe(200);
        }
        if (route === "installation") {
          const added = await request(toolAccessApp(db))
            .post(`/api/tool-connections/${connection.id}/grants/installations`)
            .send({ credentialSecretRefs: [{ ...marked, configPath: "credentials.installation" }] });
          expect(added.status, JSON.stringify(added.body?.error ?? null)).toBe(201);
        }
        await giveConnectionStyleKey(db, handMade.id, "hand_made");
        const grants = await allGrants(connection.id);
        expect(grants.some((grant) => grant.credentialSecretRefs.some((ref) => ref.madeByConnection === true))).toBe(false);

        await removeThroughRoute(connection.id);

        expect(await db.select().from(companySecrets).where(eq(companySecrets.id, handMade.id))).toEqual([]);
      } finally {
        await remote.close();
      }
    });
  });

  describe("14: an edit that leaves out a pinned header's secret ref", () => {
    it.each(["created per_user_with_fallback", "switched from per_user to per_user_with_fallback"] as const)("(i) %s: the fallback grant, the catalog refresh and the agent call keep version 1", async (form) => {
      const company = await createCompany(db);
      const pinnedValue = synthetic();
      const pinned = await createSecretThroughRoute(db, company.id, pinnedValue);
      const extra = await createSecretThroughRoute(db, company.id, synthetic());
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialPolicy: form === "created per_user_with_fallback" ? "per_user_with_fallback" : "per_user",
          credentialRefs: [headerRef(pinned.id), headerRef(extra.id, EXTRA_HEADER_PATH, "X-Extra-Key", null)],
          credentialSecretRefs: [{ ...secretRef(pinned.id), versionSelector: 1 }, secretRef(extra.id, EXTRA_HEADER_PATH)],
        });
        if (form !== "created per_user_with_fallback") {
          const switched = await patchConnection(db, connection.id, { credentialPolicy: "per_user_with_fallback" });
          expect(switched.status, JSON.stringify(switched.body?.error ?? null)).toBe(200);
        }
        await rotateThroughRoute(pinned.id, synthetic());
        const replacedValue = synthetic();
        const replaced = await createSecretThroughRoute(db, company.id, replacedValue);

        const patch = await patchConnection(db, connection.id, { credentialSecretRefs: [secretRef(replaced.id, EXTRA_HEADER_PATH)] });
        expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBe(200);

        const grant = await defaultOrganizationGrant(db, connection.id);
        expect(grant.credentialSecretRefs.filter((ref) => ref.configPath === HEADER_PATH)
          .map((ref) => `${ref.secretId}@${ref.versionSelector ?? "latest"}`)).toEqual([`${pinned.id}@1`]);
        const expected = { authorization: pinnedValue, extra: replacedValue };
        await expectRefreshSendsWith(db, connection.id, remote, expected);
        await expectCallSucceedsWith(db, company.id, connection.id, remote, expected);
      } finally {
        await remote.close();
      }
    });
  });

  describe("15: a reconnect of one header whose secret something else of this connection names", () => {
    it.each(["a second header", "an installation grant"] as const)("(j) with %s naming the secret the first header's reconnect made, a reconnect of the first header leaves that secret and its other holder alone", async (holder) => {
      const company = await createCompany(db);
      const extraSecret = await createSecretThroughRoute(db, company.id, synthetic());
      const remote = await startRecordingMcpServer();
      try {
        const { connection, madeId, made } = await sharedConnectionWithMadeSecret(company.id, remote.url, extraSecret.id);
        if (holder === "a second header") {
          const patch = await patchConnection(db, connection.id, {
            credentialRefs: [headerRef(madeId), headerRef(madeId, EXTRA_HEADER_PATH, "X-Extra-Key", null)],
          });
          expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBe(200);
          await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: made, extra: made });
        } else {
          const added = await request(toolAccessApp(db))
            .post(`/api/tool-connections/${connection.id}/grants/installations`)
            .send({ credentialSecretRefs: [secretRef(madeId, "credentials.installation")] });
          expect(added.status, JSON.stringify(added.body?.error ?? null)).toBe(201);
        }

        const next = synthetic();
        await reconnect(db, connection.id, { [HEADER_PATH]: next });

        expect((await secretRow(db, madeId)).latestVersion).toBe(1);
        expect(await secretService(db).resolveSecretValue(company.id, madeId, "latest") === made).toBe(true);
        const row = await connectionRow(db, connection.id);
        expect(row.credentialSecretRefs.find((ref) => ref.configPath === HEADER_PATH)!.secretId).not.toBe(madeId);
        if (holder === "a second header") {
          expect(row.credentialSecretRefs.find((ref) => ref.configPath === EXTRA_HEADER_PATH)!.secretId).toBe(madeId);
          await expectRefreshSendsWith(db, connection.id, remote, { authorization: next, extra: made });
          await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: next, extra: made });
        } else {
          await expectRefreshSendsWith(db, connection.id, remote, { authorization: next });
          await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: next });
        }
      } finally {
        await remote.close();
      }
    });
  });

  describe("16: an edit that names a header's path by its bare name", () => {
    it("(k) a credentialSecretRefs PATCH at authorization against the header credentials.authorization moves the readers together, and the stored lists sent back are accepted", async () => {
      const company = await createCompany(db);
      const originalValue = synthetic();
      const first = await createSecretThroughRoute(db, company.id, originalValue);
      const editedValue = synthetic();
      const second = await createSecretThroughRoute(db, company.id, editedValue);
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialRefs: [headerRef(first.id, HEADER_PATH)],
        });
        const before = await wholeState(connection.id, [first.id, second.id]);

        const patch = await patchConnection(db, connection.id, { credentialSecretRefs: [secretRef(second.id, "authorization")] });
        expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBeLessThan(500);
        if (patch.status >= 400) expect(await wholeState(connection.id, [first.id, second.id])).toEqual(before);
        const expected = { authorization: patch.status === 200 ? editedValue : originalValue };
        await expectRefreshSendsWith(db, connection.id, remote, expected);
        await expectCallSucceedsWith(db, company.id, connection.id, remote, expected);

        const read = await request(toolAccessApp(db)).get(`/api/tool-connections/${connection.id}`);
        expect(read.status).toBe(200);
        const roundTrip = await patchConnection(db, connection.id, {
          credentialRefs: read.body.credentialRefs,
          credentialSecretRefs: read.body.credentialSecretRefs,
        });
        expect(roundTrip.status, JSON.stringify(roundTrip.body?.error ?? null)).toBe(200);
        await expectRefreshSendsWith(db, connection.id, remote, expected);
        await expectCallSucceedsWith(db, company.id, connection.id, remote, expected);
      } finally {
        await remote.close();
      }
    });
  });

  describe("17: a row in another company that names this company's secret id", () => {
    it.each(["managed agent profile", "routine trigger", "secret proposal"] as const)("(l) a %s in a second company does not change what this company's reconnect rotates", async (kind) => {
      const company = await createCompany(db);
      const other = await createCompany(db);
      const remote = await startRecordingMcpServer();
      try {
        const { connection, madeId } = await sharedConnectionWithMadeSecret(company.id, remote.url);
        await nameSecretInCompany(kind, other.id, madeId);

        const next = synthetic();
        await reconnect(db, connection.id, { [HEADER_PATH]: next });

        const row = await connectionRow(db, connection.id);
        expect(row.credentialSecretRefs.map((ref) => ref.secretId)).toEqual([madeId]);
        expect((await secretRow(db, madeId)).latestVersion).toBe(2);
        await expectRefreshSendsWith(db, connection.id, remote, { authorization: next });
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: next });
      } finally {
        await remote.close();
      }
    });

    it("(l) a routine trigger in a second company does not keep this company's removal from deleting the secret its reconnect made", async () => {
      const company = await createCompany(db);
      const other = await createCompany(db);
      const remote = await startRecordingMcpServer();
      try {
        const { connection, first, madeId } = await sharedConnectionWithMadeSecret(company.id, remote.url);
        await nameSecretInCompany("routine trigger", other.id, madeId);

        const removed = await removeThroughRoute(connection.id);

        expect(await db.select().from(companySecrets).where(eq(companySecrets.id, madeId))).toEqual([]);
        // Kept: the hand-made secret the reconnect replaced.
        expect(removed.removal.secretsRetainedShared).toBe(1);
        expect((await secretRow(db, first.id)).status).toBe("active");
      } finally {
        await remote.close();
      }
    });
  });

  describe("18: the health check and the agent call send one version", () => {
    it("(m) a connection switched to shared whose grant pins version 1: the health check, the catalog refresh and the agent call all send version 1", async () => {
      const company = await createCompany(db);
      const pinnedValue = synthetic();
      const pinned = await createSecretThroughRoute(db, company.id, pinnedValue);
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialPolicy: "per_user",
          credentialRefs: [headerRef(pinned.id)],
          credentialSecretRefs: [{ ...secretRef(pinned.id), versionSelector: 1 }],
        });
        const switched = await patchConnection(db, connection.id, { credentialPolicy: "shared" });
        expect(switched.status, JSON.stringify(switched.body?.error ?? null)).toBe(200);
        const expected = { authorization: pinnedValue };
        await expectRefreshSendsWith(db, connection.id, remote, expected);
        await rotateThroughRoute(pinned.id, synthetic());

        await expectCallSucceedsWith(db, company.id, connection.id, remote, expected);
        await expectHealthSendsWith(connection.id, remote, expected);
        await expectRefreshSendsWith(db, connection.id, remote, expected);
      } finally {
        await remote.close();
      }
    });
  });

  describe("19: a per_user_with_fallback connection created with credentialRefs alone", () => {
    it("(n) the fallback grant holds the header's company secret, and the agent call and the catalog refresh send it", async () => {
      const company = await createCompany(db);
      const value = synthetic();
      const secret = await createSecretThroughRoute(db, company.id, value);
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialPolicy: "per_user_with_fallback",
          credentialRefs: [headerRef(secret.id)],
        });

        const grant = await defaultOrganizationGrant(db, connection.id);
        expect(grant.status).toBe("active");
        expect(grant.credentialSecretRefs.map((ref) => `${ref.configPath}:${ref.secretId}`)).toEqual([`${HEADER_PATH}:${secret.id}`]);
        await expectRefreshSendsWith(db, connection.id, remote, { authorization: value });
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: value });
      } finally {
        await remote.close();
      }
    });
  });

  describe("20: a reconnect and a header-removing edit started together on a fallback connection", () => {
    it("20 repetitions leave the removed header gone, the fallback grant matching, and hand-made secrets untouched", async () => {
      const reconnectDb = createDb(tempDb!.connectionString);
      const editDb = createDb(tempDb!.connectionString);
      const failures: string[] = [];
      try {
        for (let repetition = 0; repetition < 20; repetition++) {
          const company = await createCompany(db);
          const authValue = synthetic();
          const extraValue = synthetic();
          const authSecret = await createSecretThroughRoute(db, company.id, authValue);
          const extraSecret = await createSecretThroughRoute(db, company.id, extraValue);
          const remote = await startRecordingMcpServer();
          try {
            const connection = await createConnectionThroughRoute(db, company.id, {
              config: { url: remote.url },
              credentialPolicy: "per_user_with_fallback",
              credentialRefs: [
                headerRef(authSecret.id),
                headerRef(extraSecret.id, EXTRA_HEADER_PATH, "X-Extra-Key", null),
              ],
              credentialSecretRefs: [
                secretRef(authSecret.id, HEADER_PATH),
                secretRef(extraSecret.id, EXTRA_HEADER_PATH),
              ],
            });
            const authVersionBefore = (await secretRow(db, authSecret.id)).latestVersion;
            const extraVersionBefore = (await secretRow(db, extraSecret.id)).latestVersion;
            const replacement = synthetic();
            let release!: () => void;
            const barrier = new Promise<void>((resolve) => { release = resolve; });
            const reconnectStarted = barrier.then(() =>
              reconnectRequest(reconnectDb, connection.id, { [HEADER_PATH]: replacement }));
            const editStarted = barrier.then(() =>
              patchConnection(editDb, connection.id, {
                credentialRefs: [headerRef(authSecret.id)],
                credentialSecretRefs: [secretRef(authSecret.id, HEADER_PATH)],
              }));
            release();
            const [reconnected, edited] = await Promise.all([reconnectStarted, editStarted]);
            const problems: string[] = [];
            if (reconnected.status !== 200) {
              problems.push(`reconnect status ${reconnected.status} ${JSON.stringify(reconnected.body?.details ?? reconnected.body?.error ?? null)}`);
            }
            if (edited.status !== 200) {
              problems.push(`edit status ${edited.status} ${JSON.stringify(edited.body?.error ?? null)}`);
            }
            if (problems.length === 0) {
              const row = await connectionRow(db, connection.id);
              const grant = await defaultOrganizationGrant(db, connection.id);
              const allSecretIds = [...new Set([
                ...row.credentialRefs.map((ref) => ref.secretId),
                ...row.credentialSecretRefs.map((ref) => ref.secretId),
                ...grant.credentialSecretRefs.map((ref) => ref.secretId),
              ])];
              for (const secretId of allSecretIds) {
                const secret = await secretRow(db, secretId);
                if (!secret || secret.companyId !== company.id || secret.scope !== "company") {
                  problems.push(`secret ${secretId} does not belong to company ${company.id} (company=${secret?.companyId}, scope=${secret?.scope})`);
                }
                const bindings = await connectionBindings(db, secretId, connection.id);
                if (bindings.length === 0) {
                  problems.push(`secret ${secretId} has no binding on connection ${connection.id}`);
                }
              }
              if (row.credentialRefs.some((ref) => ref.name === EXTRA_HEADER_PATH)) {
                problems.push(`credentialRefs still names removed header ${EXTRA_HEADER_PATH}`);
              }
              if (row.credentialSecretRefs.some((ref) => ref.configPath === EXTRA_HEADER_PATH)) {
                problems.push(`credentialSecretRefs still names removed header ${EXTRA_HEADER_PATH}`);
              }
              if (grant.credentialSecretRefs.some((ref) => ref.configPath === EXTRA_HEADER_PATH)) {
                problems.push(`fallback grant still names removed header ${EXTRA_HEADER_PATH}`);
              }
              const extraBindings = await connectionBindings(db, extraSecret.id, connection.id);
              if (extraBindings.length > 0) {
                problems.push(`removed header secret still has binding ${extraBindings.join(",")}`);
              }
              if (JSON.stringify(grant.credentialSecretRefs) !== JSON.stringify(row.credentialSecretRefs)) {
                problems.push(`fallback grant ${JSON.stringify(grant.credentialSecretRefs)} does not match connection ${JSON.stringify(row.credentialSecretRefs)}`);
              }
              const authAfter = await secretRow(db, authSecret.id);
              const extraAfter = await secretRow(db, extraSecret.id);
              if (authAfter.latestVersion !== authVersionBefore) {
                problems.push(`hand-made auth secret rotated from ${authVersionBefore} to ${authAfter.latestVersion}`);
              }
              if (extraAfter.latestVersion !== extraVersionBefore) {
                problems.push(`hand-made extra secret rotated from ${extraVersionBefore} to ${extraAfter.latestVersion}`);
              }
            }
            if (problems.length > 0) failures.push(`repetition ${repetition + 1}: ${problems.join("; ")}`);
          } finally {
            await remote.close();
          }
        }
        expect(failures, failures.slice(0, 5).join("\n")).toEqual([]);
      } finally {
        await reconnectDb.$client.end({ timeout: 1 });
        await editDb.$client.end({ timeout: 1 });
      }
    });
  });

  describe("21: a fallback reconnect and a header-removing edit, each order forced by a held row lock", () => {
    it.each(["reconnect first", "edit first"] as const)("(o) %s: the removed header is gone everywhere, the fallback grant matches the connection, and the readers agree", async (order) => {
      const company = await createCompany(db);
      const remote = await startRecordingMcpServer();
      try {
        const { connection, first, second, values } = await fallbackConnectionWithTwoHeaders(company.id, remote.url);
        const replacement = synthetic();
        const reconnectStart = () => reconnectRequest(db, connection.id, { [HEADER_PATH]: replacement });
        const editStart = () => patchConnection(db, connection.id, {
          credentialRefs: [headerRef(first.id)],
          credentialSecretRefs: [secretRef(first.id)],
        });
        const [reconnected, edited] = order === "reconnect first"
          ? await inLockOrder(connection.id, [reconnectStart, editStart])
          : await inLockOrder(connection.id, [editStart, reconnectStart]).then(([edit, recon]) => [recon, edit]);
        expect(reconnected!.status, JSON.stringify(reconnected!.body?.details ?? reconnected!.body?.error ?? null)).toBe(200);
        expect(edited!.status, JSON.stringify(edited!.body?.error ?? null)).toBe(200);

        const row = await connectionRow(db, connection.id);
        const grant = await defaultOrganizationGrant(db, connection.id);
        expect(grant.status).toBe("active");
        expect(row.credentialRefs.some((ref) => ref.name === EXTRA_HEADER_PATH)).toBe(false);
        expect(row.credentialSecretRefs.some((ref) => ref.configPath === EXTRA_HEADER_PATH)).toBe(false);
        expect(grant.credentialSecretRefs).toEqual(row.credentialSecretRefs);
        expect(await connectionBindings(db, second.id, connection.id)).toEqual([]);
        for (const secretId of new Set(row.credentialSecretRefs.map((ref) => ref.secretId)))
          expect(await connectionBindings(db, secretId, connection.id)).toEqual([`${HEADER_PATH}@latest`]);
        expect((await secretRow(db, first.id)).latestVersion).toBe(1);
        expect((await secretRow(db, second.id)).latestVersion).toBe(1);

        // The edit named the first header's secret: written last, it stands.
        const expected = { authorization: order === "reconnect first" ? values.authorization : replacement };
        await expectRefreshSendsWith(db, connection.id, remote, expected);
        await expectCallSucceedsWith(db, company.id, connection.id, remote, expected);
        expect(remote.toolCalls().at(-1)!.headers["x-extra-key"]).toBeUndefined();
      } finally {
        await remote.close();
      }
    });
  });

  // A local OAuth server with dynamic client registration and a public client
  // (no client secret), whose MCP endpoint answers only the token it issued.
  async function startOAuthMcpServer(hooks: { onRefresh?: () => Promise<unknown>; onMcp?: () => Promise<unknown>; endSignIn?: () => boolean; tool?: string } = {}) {
    const accessToken = synthetic();
    const refreshedToken = synthetic();
    let refused = false;
    let refreshes = 0;
    let receivedRefreshedToken = false;
    const authorizations: string[] = [];
    const received: RecordedRequest["headers"][] = [];
    const receivedRefreshTokens: string[] = [];
    const refreshToken = synthetic();
    let origin = "";
    const server = createServer((req, res) => {
      const chunks: Buffer[] = [];
      req.on("data", (chunk) => chunks.push(Buffer.from(chunk)));
      req.on("end", async () => {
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
          const issue = (token: string) => json({ access_token: token, refresh_token: refreshToken, expires_in: 3600, token_type: "Bearer", scope: "tools.read offline_access" });
          if (new URLSearchParams(body).get("grant_type") !== "refresh_token") {
            issue(accessToken);
            return;
          }
          refreshes += 1;
          receivedRefreshTokens.push(new URLSearchParams(body).get("refresh_token") ?? "");
          if (hooks.endSignIn?.()) {
            json({ error: "invalid_grant" }, 400);
            return;
          }
          void Promise.resolve(hooks.onRefresh?.()).then(() => issue(refreshedToken), () => json({ error: "server_error" }, 500));
          return;
        }
        if (path === "/mcp") {
          authorizations.push(String(req.headers.authorization ?? null));
          received.push(req.headers);
          await hooks.onMcp?.();
          if (req.headers.authorization === `Bearer ${refreshedToken}`) receivedRefreshedToken = true;
          else if (refused || req.headers.authorization !== `Bearer ${accessToken}`) {
            res.setHeader("www-authenticate", `Bearer resource_metadata="${origin}/.well-known/oauth-protected-resource/mcp"`);
            json({}, 401);
            return;
          }
          const rpc = JSON.parse(body || "{}") as { id?: unknown; method?: string };
          if (rpc.id === undefined) {
            res.writeHead(202).end();
            return;
          }
          json({ jsonrpc: "2.0", id: rpc.id, result: rpc.method === "initialize"
            ? { protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "synthetic-oauth", version: "0.0.0" } }
            : rpc.method === "tools/call" ? { content: [{ type: "text", text: "recorded" }], structuredContent: { recorded: true } }
              : { tools: [{ name: hooks.tool ?? "list_things", description: "List things", inputSchema: { type: "object", properties: {} }, annotations: { readOnlyHint: true } }] } });
          return;
        }
        json({}, 404);
      });
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const address = server.address();
    if (!address || typeof address === "string") throw new Error("Expected a TCP address for the OAuth server");
    origin = `http://127.0.0.1:${address.port}`;
    return {
      origin,
      accessToken,
      refreshToken,
      receivedRefreshTokens: () => [...receivedRefreshTokens],
      refreshedToken,
      refuseIssuedTokens: () => { refused = true; },
      refreshes: () => refreshes,
      receivedRefreshedToken: () => receivedRefreshedToken,
      authorizations: () => [...authorizations],
      received: () => [...received],
      close: () => new Promise<void>((resolve, reject) => {
        server.closeAllConnections();
        server.close((error) => (error ? reject(error) : resolve()));
      }),
    };
  }

  describe("22: a reconnect at the full path of a header stored by its bare name, after a policy change", () => {
    it.each(["shared", "per_user_with_fallback"] as const)("(p) switched from per_user to %s: the reconnect replaces the bare ref, the old secret keeps no binding, and the stored lists are accepted when submitted again", async (policy) => {
      const company = await createCompany(db);
      const originalValue = synthetic();
      const original = await createSecretThroughRoute(db, company.id, originalValue);
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialPolicy: "per_user",
          credentialRefs: [headerRef(original.id, "authorization")],
          credentialSecretRefs: [secretRef(original.id, "authorization")],
        });
        const switched = await patchConnection(db, connection.id, { credentialPolicy: policy });
        expect(switched.status, JSON.stringify(switched.body?.error ?? null)).toBe(200);

        const next = synthetic();
        await reconnect(db, connection.id, { [HEADER_PATH]: next });

        const row = await connectionRow(db, connection.id);
        expect(row.credentialSecretRefs.map((ref) => ref.configPath)).toEqual([HEADER_PATH]);
        const made = row.credentialSecretRefs[0]!.secretId;
        expect(made).not.toBe(original.id);
        expect(row.credentialRefs.map((ref) => `${ref.name}:${ref.secretId}`)).toEqual([`${HEADER_PATH}:${made}`]);
        expect((await defaultOrganizationGrant(db, connection.id)).credentialSecretRefs).toEqual(row.credentialSecretRefs);
        expect(await connectionBindings(db, original.id, connection.id)).toEqual([]);
        expect(await connectionBindings(db, made, connection.id)).toEqual([`${HEADER_PATH}@latest`]);
        await expectSecretKept(company.id, original.id, originalValue);

        const read = await request(toolAccessApp(db)).get(`/api/tool-connections/${connection.id}`);
        expect(read.status).toBe(200);
        const roundTrip = await patchConnection(db, connection.id, {
          credentialRefs: read.body.credentialRefs,
          credentialSecretRefs: read.body.credentialSecretRefs,
        });
        expect(roundTrip.status, JSON.stringify(roundTrip.body?.error ?? null)).toBe(200);
        await expectRefreshSendsWith(db, connection.id, remote, { authorization: next });
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: next });
      } finally {
        await remote.close();
      }
    });
  });

  describe("23: an edit that only spells a header's name in full, after a policy change", () => {
    it.each(["per_user_with_fallback", "shared"] as const)("(q) switched from per_user to %s: the organization grant follows the spelling, and the health check, the catalog refresh and the agent call carry the key", async (policy) => {
      const company = await createCompany(db);
      const value = synthetic();
      const secret = await createSecretThroughRoute(db, company.id, value);
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialPolicy: "per_user",
          credentialRefs: [headerRef(secret.id, "authorization")],
          credentialSecretRefs: [secretRef(secret.id, "authorization")],
        });
        const switched = await patchConnection(db, connection.id, { credentialPolicy: policy });
        expect(switched.status, JSON.stringify(switched.body?.error ?? null)).toBe(200);

        const respelled = await patchConnection(db, connection.id, { credentialRefs: [headerRef(secret.id, HEADER_PATH)] });
        expect(respelled.status, JSON.stringify(respelled.body?.error ?? null)).toBe(200);

        const row = await connectionRow(db, connection.id);
        expect(row.credentialSecretRefs.map((ref) => `${ref.configPath}:${ref.secretId}@${ref.versionSelector ?? "latest"}`))
          .toEqual([`${HEADER_PATH}:${secret.id}@latest`]);
        const grant = await defaultOrganizationGrant(db, connection.id);
        expect(grant.status).toBe("active");
        expect(grant.credentialSecretRefs.map((ref) => `${ref.configPath}:${ref.secretId}@${ref.versionSelector ?? "latest"}`))
          .toEqual([`${HEADER_PATH}:${secret.id}@latest`]);
        await expectHealthSendsWith(connection.id, remote, { authorization: value });
        await expectRefreshSendsWith(db, connection.id, remote, { authorization: value });
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: value });
        expect(await connectionBindings(db, secret.id, connection.id)).toEqual([`${HEADER_PATH}@latest`]);
        expect((await secretRow(db, secret.id)).latestVersion).toBe(1);
      } finally {
        await remote.close();
      }
    });
  });

  describe("24: a completed sign-in, then Remove", () => {
    it("(r) the refs the sign-in wrote carry the mark, and their secrets are removed; so is a secret with a key of connection setup that an edit placed at oauth.client_secret", async () => {
      const company = await createCompany(db);
      await db.insert(companyMemberships).values({
        companyId: company.id, principalType: "user", principalId: BOARD_USER, status: "active", membershipRole: "admin",
      });
      const handMade = await createSecretThroughRoute(db, company.id, synthetic());
      const provider = await startOAuthMcpServer();
      try {
        const app = toolAccessApp(db);
        const connected = await request(app).post(`/api/companies/${company.id}/tools/apps/connect`)
          .send({ link: `${provider.origin}/mcp`, name: `Signed in ${randomUUID()}`, grantKind: "organization" });
        expect(connected.status, JSON.stringify(connected.body?.error ?? null)).toBe(201);
        const connectionId = connected.body.connectionId as string;
        const state = new URL(connected.body.auth.startUrl).searchParams.get("state");
        expect(state).toBeTruthy();
        const completed = await request(app).get("/api/tools/oauth/callback")
          .query({ state, code: "synthetic-code", iss: provider.origin });
        expect(completed.status, JSON.stringify(completed.body?.error ?? null)).toBe(200);
        const finished = await request(app).post(`/api/companies/${company.id}/tools/apps/${connectionId}/finish`)
          .send({ enabledCatalogEntryIds: completed.body.catalog.map((entry: { id: string }) => entry.id), askFirstCatalogEntryIds: [], access: "all_agents" });
        expect(finished.status, JSON.stringify(finished.body?.error ?? null)).toBe(200);

        // What the sign-in wrote: its token refs, each marked as the connection's own.
        const signedIn = await connectionRow(db, connectionId);
        const signInRefs = signedIn.credentialSecretRefs.filter((ref) => ref.configPath.startsWith("oauth."));
        expect(signInRefs.map((ref) => ref.configPath).sort()).toEqual(["oauth.access_token", "oauth.refresh_token"]);
        expect(signInRefs.every((ref) => ref.madeByConnection === true)).toBe(true);
        const grantRefs = (await allGrants(connectionId)).flatMap((grant) => grant.credentialSecretRefs);
        expect(grantRefs.filter((ref) => ref.configPath.startsWith("oauth.")).every((ref) => ref.madeByConnection === true)).toBe(true);
        const signInSecretIds = [...new Set([...signInRefs, ...grantRefs].map((ref) => ref.secretId))];
        expect((await companyScopedIds(signInSecretIds)).sort()).toEqual([...signInSecretIds].sort());

        // An edit places a secret at an OAuth path the sign-in left empty; its key then moves to setup's namespace.
        const read = await request(app).get(`/api/tool-connections/${connectionId}`);
        expect(read.status).toBe(200);
        const patch = await patchConnection(db, connectionId, {
          credentialSecretRefs: [...read.body.credentialSecretRefs, oauthClientSecretRef(handMade.id)],
        });
        expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBe(200);
        await giveConnectionStyleKey(db, handMade.id, "oauth_client_secret");
        expect((await connectionRow(db, connectionId)).credentialSecretRefs.find((ref) => ref.secretId === handMade.id)?.madeByConnection)
          .toBeUndefined();

        const removed = await removeThroughRoute(connectionId);

        for (const secretId of [...signInSecretIds, handMade.id])
          expect(await db.select().from(companySecrets).where(eq(companySecrets.id, secretId))).toEqual([]);
        expect(removed.removal.secretsRevoked).toBe(signInSecretIds.length + 1);
        expect(removed.removal.secretsRetainedShared).toBe(0);
      } finally {
        await provider.close();
      }
    });
  });

  // A local port nothing listens on, so an SSH probe fails at once.
  async function closedPort() {
    const server = createServer();
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const address = server.address();
    if (!address || typeof address === "string") throw new Error("Expected a TCP address");
    await new Promise<void>((resolve, reject) => server.close((error) => (error ? reject(error) : resolve())));
    return address.port;
  }

  function environmentsApp() {
    return boardApp(environmentRoutes(db));
  }

  function sshConfig(port: number, privateKeySecretId: string) {
    return {
      host: "127.0.0.1", port, username: "synthetic", remoteWorkspacePath: "/synthetic", strictHostKeyChecking: false,
      privateKeySecretRef: { type: "secret_ref", secretId: privateKeySecretId, version: "latest" },
    };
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

  // The refs an older sign-in wrote: the same refs, without the mark; and its
  // token secrets, without a system purpose.
  async function asAnOlderSignInLeftIt(connectionId: string) {
    const unmark = <T extends { madeByConnection?: true }>(refs: T[]) => refs.map(({ madeByConnection: _mark, ...ref }) => ref);
    const row = await connectionRow(db, connectionId);
    const tokenIds = row.credentialSecretRefs
      .filter((ref) => ref.configPath === "oauth.access_token" || ref.configPath === "oauth.refresh_token").map((ref) => ref.secretId);
    await db.update(toolConnections).set({ credentialSecretRefs: unmark(row.credentialSecretRefs) })
      .where(eq(toolConnections.id, connectionId));
    for (const grant of await db.select().from(connectionGrants).where(eq(connectionGrants.connectionId, connectionId))) {
      await db.update(connectionGrants).set({ credentialSecretRefs: unmark(grant.credentialSecretRefs) })
        .where(eq(connectionGrants.id, grant.id));
    }
    if (tokenIds.length > 0) await db.update(companySecrets).set({ systemPurpose: null }).where(inArray(companySecrets.id, tokenIds));
  }

  describe("25: an older sign-in's tokens, which carry no mark, then Remove", () => {
    it("(s) while the connection holds them, the tokens can be neither bound to an environment nor read by a draft probe; Remove deletes both, and keeps a secret with a key of its own at oauth.client_secret, which can be both", async () => {
      const company = await createCompany(db);
      await db.insert(companyMemberships).values({
        companyId: company.id, principalType: "user", principalId: BOARD_USER, status: "active", membershipRole: "admin",
      });
      const port = await closedPort();
      const handMadeValue = synthetic();
      const handMade = await createSecretThroughRoute(db, company.id, handMadeValue);
      const provider = await startOAuthMcpServer();
      try {
        const app = toolAccessApp(db);
        const connected = await request(app).post(`/api/companies/${company.id}/tools/apps/connect`)
          .send({ link: `${provider.origin}/mcp`, name: `Signed in ${randomUUID()}`, grantKind: "organization" });
        expect(connected.status, JSON.stringify(connected.body?.error ?? null)).toBe(201);
        const connectionId = connected.body.connectionId as string;
        const state = new URL(connected.body.auth.startUrl).searchParams.get("state");
        expect(state).toBeTruthy();
        const completed = await request(app).get("/api/tools/oauth/callback")
          .query({ state, code: "synthetic-code", iss: provider.origin });
        expect(completed.status, JSON.stringify(completed.body?.error ?? null)).toBe(200);
        const finished = await request(app).post(`/api/companies/${company.id}/tools/apps/${connectionId}/finish`)
          .send({ enabledCatalogEntryIds: completed.body.catalog.map((entry: { id: string }) => entry.id), askFirstCatalogEntryIds: [], access: "all_agents" });
        expect(finished.status, JSON.stringify(finished.body?.error ?? null)).toBe(200);

        await asAnOlderSignInLeftIt(connectionId);
        const tokenRefs = (await connectionRow(db, connectionId)).credentialSecretRefs.filter((ref) => ref.configPath.startsWith("oauth."));
        expect(tokenRefs.map((ref) => ref.configPath).sort()).toEqual(["oauth.access_token", "oauth.refresh_token"]);
        const grantRefs = (await allGrants(connectionId)).flatMap((grant) => grant.credentialSecretRefs);
        expect([...tokenRefs, ...grantRefs].some((ref) => ref.madeByConnection === true)).toBe(false);
        const tokens = Object.fromEntries(tokenRefs.map((ref) => [ref.configPath, ref.secretId]));
        expect((await companyScopedIds(Object.values(tokens))).sort()).toEqual(Object.values(tokens).sort());

        // While the connection holds them, neither token can be bound or read without a binding.
        for (const secretId of Object.values(tokens)) {
          expect((await bindToEnvironment(company.id, port, secretId)).status).toBe(403);
          expect((await readInDraftProbe(company.id, port, secretId)).status).toBe(403);
        }

        const read = await request(app).get(`/api/tool-connections/${connectionId}`);
        expect(read.status).toBe(200);
        const patch = await patchConnection(db, connectionId, {
          credentialSecretRefs: [...read.body.credentialSecretRefs, oauthClientSecretRef(handMade.id)],
        });
        expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBe(200);

        const removed = await removeThroughRoute(connectionId);
        expect(removed.removal.secretsRevoked).toBe(2);
        expect(removed.removal.secretsRetainedShared).toBe(1);
        expect(await db.select().from(companySecrets).where(inArray(companySecrets.id, Object.values(tokens)))).toEqual([]);

        // The hand-made secret at oauth.client_secret is not a sign-in token: it stays usable.
        await expectSecretKept(company.id, handMade.id, handMadeValue);
        const bound = await bindToEnvironment(company.id, port, handMade.id);
        expect(bound.status, JSON.stringify(bound.body?.error ?? null)).toBe(201);
        const probed = await readInDraftProbe(company.id, port, handMade.id);
        expect(probed.status, JSON.stringify(probed.body?.error ?? null)).toBe(200);
        expect(probed.body.ok).toBe(false);
      } finally {
        await provider.close();
      }
    });

    it("(s) guard: a hand-made secret an environment already holds, which a new connection names at oauth.access_token, still reaches that environment after Remove", async () => {
      const company = await createCompany(db);
      await db.insert(companyMemberships).values({
        companyId: company.id, principalType: "user", principalId: BOARD_USER, status: "active", membershipRole: "admin",
      });
      const port = await closedPort();
      const heldValue = synthetic();
      const held = await createSecretThroughRoute(db, company.id, heldValue);
      const environment = await bindToEnvironment(company.id, port, held.id);
      expect(environment.status, JSON.stringify(environment.body?.error ?? null)).toBe(201);
      const probeSaved = () => request(environmentsApp()).post(`/api/environments/${environment.body.id}/probe`)
        .query({ companyId: company.id }).send({});
      const before = await probeSaved();
      expect(before.status, JSON.stringify(before.body?.error ?? null)).toBe(200);

      const first = await createSecretThroughRoute(db, company.id, synthetic());
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialRefs: [headerRef(first.id)],
          credentialSecretRefs: [secretRef(first.id), { ...secretRef(held.id, "oauth.access_token"), required: false, label: "OAuth access token" }],
        });
        await giveConnectionStyleKey(db, held.id, "oauth_access_token");
        expect((await bindToEnvironment(company.id, port, held.id)).status).toBe(403);

        const removed = await removeThroughRoute(connection.id);
        expect(removed.removal.secretsRevoked).toBe(0);

        await expectSecretKept(company.id, held.id, heldValue);
        const after = await probeSaved();
        expect(after.status, JSON.stringify(after.body?.error ?? null)).toBe(200);
        expect(after.body).toMatchObject({ ok: before.body.ok, driver: "ssh" });
      } finally {
        await remote.close();
      }
    });
  });

  // An edit that sends both lists asks for both. Where the headers name a
  // credential and the secret refs leave its path out, the header's secret and
  // version as sent are what the edit asks for, and the stored ref and the
  // organization grant take them. Where both lists name one path with another
  // secret or version, the edit asks for two things that cannot both be
  // stored: it is refused before anything is written. Lists that name what
  // the row already holds there, sent back as they are, are not refused.
  describe("26: an edit of both lists at a header's path", () => {
    // A shared or fallback connection whose header is pinned to version 1 of a
    // secret that has a version 2, in both lists, with a second header.
    async function pinnedConnection(companyId: string, url: string, policy: "shared" | "per_user_with_fallback") {
      const values = { first: synthetic(), second: synthetic(), extra: synthetic() };
      const pinned = await createSecretThroughRoute(db, companyId, values.first);
      await rotateThroughRoute(pinned.id, values.second);
      const extra = await createSecretThroughRoute(db, companyId, values.extra);
      const connection = await createConnectionThroughRoute(db, companyId, {
        config: { url },
        credentialPolicy: policy,
        credentialRefs: [{ ...headerRef(pinned.id), version: 1 }, headerRef(extra.id, EXTRA_HEADER_PATH, "X-Extra-Key", null)],
        credentialSecretRefs: [{ ...secretRef(pinned.id), versionSelector: 1 }, secretRef(extra.id, EXTRA_HEADER_PATH)],
      });
      return { connection, pinned, extra, values };
    }

    // What each list and the default organization grant name at the header's path.
    async function atHeaderPath(connectionId: string) {
      const row = await connectionRow(db, connectionId);
      const grant = await defaultOrganizationGrant(db, connectionId);
      const header = row.credentialRefs.find((ref) => ref.name === HEADER_PATH);
      const secret = (refs: Array<{ configPath: string; secretId: string; versionSelector?: unknown }>) => refs
        .filter((ref) => ref.configPath === HEADER_PATH).map((ref) => `${ref.secretId}@${ref.versionSelector ?? "latest"}`);
      return {
        header: header ? `${header.secretId}@${header.version ?? "latest"}` : null,
        connection: secret(row.credentialSecretRefs),
        grant: secret(grant.credentialSecretRefs),
      };
    }

    it.each(["shared", "per_user_with_fallback"] as const)("(%s) headers that move the pinned header to latest, with secret refs that leave its path out, store latest in both lists and on the grant, and the agent call sends version 2", async (policy) => {
      const company = await createCompany(db);
      const remote = await startRecordingMcpServer();
      try {
        const { connection, pinned, extra, values } = await pinnedConnection(company.id, remote.url, policy);
        const patch = await patchConnection(db, connection.id, {
          credentialRefs: [headerRef(pinned.id), headerRef(extra.id, EXTRA_HEADER_PATH, "X-Extra-Key", null)],
          credentialSecretRefs: [secretRef(extra.id, EXTRA_HEADER_PATH)],
        });
        expect({ status: patch.status, stored: await atHeaderPath(connection.id) }).toEqual({
          status: 200,
          stored: { header: `${pinned.id}@latest`, connection: [`${pinned.id}@latest`], grant: [`${pinned.id}@latest`] },
        });
        await expectRefreshSendsWith(db, connection.id, remote, { authorization: values.second, extra: values.extra });
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: values.second, extra: values.extra });
      } finally {
        await remote.close();
      }
    });

    it.each(["version", "secret"] as const)("(shared) headers and secret refs that name another %s at the header's path are refused, and nothing is stored", async (difference) => {
      const company = await createCompany(db);
      const remote = await startRecordingMcpServer();
      try {
        const { connection, pinned, extra, values } = await pinnedConnection(company.id, remote.url, "shared");
        const other = await createSecretThroughRoute(db, company.id, synthetic());
        const tracked = [pinned.id, extra.id, other.id];
        const before = await wholeState(connection.id, tracked);
        const patch = await patchConnection(db, connection.id, {
          credentialRefs: [
            difference === "version" ? headerRef(pinned.id) : { ...headerRef(other.id), version: 1 },
            headerRef(extra.id, EXTRA_HEADER_PATH, "X-Extra-Key", null),
          ],
          credentialSecretRefs: [{ ...secretRef(pinned.id), versionSelector: 1 }, secretRef(extra.id, EXTRA_HEADER_PATH)],
        });
        expect({ status: patch.status, code: patch.body?.details?.code ?? null, unchanged: isDeepStrictEqual(await wholeState(connection.id, tracked), before) })
          .toEqual({ status: 422, code: "credential_lists_disagree", unchanged: true });
        await expectRefreshSendsWith(db, connection.id, remote, { authorization: values.first, extra: values.extra });
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: values.first, extra: values.extra });
      } finally {
        await remote.close();
      }
    });

    it("(guard) a row whose lists disagree, left so by a policy change with no credential edit, answers 200 when both lists are sent back as read", async () => {
      const company = await createCompany(db);
      const remote = await startRecordingMcpServer();
      try {
        const pinned = await createSecretThroughRoute(db, company.id, synthetic());
        await rotateThroughRoute(pinned.id, synthetic());
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url },
          credentialPolicy: "per_user",
          credentialRefs: [headerRef(pinned.id)],
          credentialSecretRefs: [{ ...secretRef(pinned.id), versionSelector: 1 }],
        });
        const switched = await patchConnection(db, connection.id, { credentialPolicy: "shared" });
        expect(switched.status, JSON.stringify(switched.body?.error ?? null)).toBe(200);
        const read = await request(toolAccessApp(db)).get(`/api/tool-connections/${connection.id}`);
        expect(read.status).toBe(200);
        expect(read.body.credentialRefs[0].version ?? "latest").toBe("latest");
        const patch = await patchConnection(db, connection.id, {
          credentialRefs: read.body.credentialRefs, credentialSecretRefs: read.body.credentialSecretRefs,
        });
        expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBe(200);
      } finally {
        await remote.close();
      }
    });
  });

  describe("27: what an edit stores, read back", () => {
    it("(shared) a rename that commits while a pin edit of the credentials waits for the row keeps its name, and the pin is stored", async () => {
      const company = await createCompany(db);
      const remote = await startRecordingMcpServer();
      try {
        const pinned = await createSecretThroughRoute(db, company.id, synthetic());
        await rotateThroughRoute(pinned.id, synthetic());
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url }, credentialRefs: [headerRef(pinned.id)], credentialSecretRefs: [secretRef(pinned.id)],
        });
        const renamed = `Renamed ${randomUUID()}`;
        const [rename, pin] = await inLockOrder(connection.id, [
          () => patchConnection(db, connection.id, { name: renamed }),
          () => patchConnection(db, connection.id, { credentialSecretRefs: [{ ...secretRef(pinned.id), versionSelector: 1 }] }),
        ]);
        const row = await connectionRow(db, connection.id);
        expect({
          answers: [rename!.status, pin!.status],
          name: row.name,
          pin: row.credentialSecretRefs.map((ref) => `${ref.configPath}=${ref.secretId}@${ref.versionSelector ?? "latest"}`),
        }).toEqual({ answers: [200, 200], name: renamed, pin: [`${HEADER_PATH}=${pinned.id}@1`] });
      } finally {
        await remote.close();
      }
    });

    it.each(["shared", "per_user_with_fallback"] as const)("(%s) an edit that changes only a secret ref's label stores it on the connection, on the organization grant and on the binding", async (policy) => {
      const company = await createCompany(db);
      const remote = await startRecordingMcpServer();
      try {
        const secret = await createSecretThroughRoute(db, company.id, synthetic());
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url }, credentialPolicy: policy, credentialRefs: [headerRef(secret.id)], credentialSecretRefs: [secretRef(secret.id)],
        });
        const patch = await patchConnection(db, connection.id, { credentialSecretRefs: [{ ...secretRef(secret.id), label: "Relabelled key" }] });
        expect(patch.status, JSON.stringify(patch.body?.error ?? null)).toBe(200);
        const labelAt = (refs: Array<{ configPath: string; label?: string | null }>) => refs.filter((ref) => ref.configPath === HEADER_PATH).map((ref) => ref.label ?? null);
        const bindings = await db.select().from(companySecretBindings).where(and(
          eq(companySecretBindings.targetType, "tool_connection"), eq(companySecretBindings.targetId, connection.id), eq(companySecretBindings.configPath, HEADER_PATH)));
        expect({
          connection: labelAt((await connectionRow(db, connection.id)).credentialSecretRefs),
          grant: labelAt((await defaultOrganizationGrant(db, connection.id)).credentialSecretRefs),
          binding: bindings.map((binding) => binding.label),
        }).toEqual({ connection: ["Relabelled key"], grant: ["Relabelled key"], binding: ["Relabelled key"] });
      } finally {
        await remote.close();
      }
    });
  });

  // A health check or catalog refresh reads the connection row, then reads the
  // default organization grant on its way to the remote server. An edit that
  // commits between the two reads must not make the check judge the row it read
  // before the edit against the grant the edit wrote. The case parks the check
  // between its two reads with a lock on `tool_applications`, which the check
  // reads there, held in the test's own database; the edit's commit is that
  // transaction's: it stores what an edit removing the second header stores
  // (the connection's two lists and the default grant's refs), then commits and
  // so releases the check.
  describe("28: a check that an edit's commit overtakes between its two reads", () => {
    async function connectionWithTwoHeaders(companyId: string, url: string, policy: "shared" | "per_user_with_fallback") {
      const authorization = synthetic();
      const first = await createSecretThroughRoute(db, companyId, authorization);
      const second = await createSecretThroughRoute(db, companyId, synthetic());
      const connection = await createConnectionThroughRoute(db, companyId, {
        config: { url },
        credentialPolicy: policy,
        credentialRefs: [headerRef(first.id), headerRef(second.id, EXTRA_HEADER_PATH, "X-Extra-Key", null)],
        credentialSecretRefs: [secretRef(first.id), secretRef(second.id, EXTRA_HEADER_PATH)],
      });
      return { connection, first, authorization };
    }

    // Starts `check`, waits until it waits on the held lock, stores the edit
    // in the lock's transaction and commits it, then waits for the check.
    async function overtakenByAnEdit<T>(connectionId: string, firstId: string, check: () => PromiseLike<T>) {
      let checked!: Promise<T>;
      await db.transaction(async (tx) => {
        await tx.execute(sql`lock table tool_applications in access exclusive mode`);
        checked = Promise.resolve(check());
        await untilLockWaiters(1);
        await tx.update(toolConnections).set({
          credentialRefs: [headerRef(firstId)], credentialSecretRefs: [secretRef(firstId)], updatedAt: new Date(),
        }).where(eq(toolConnections.id, connectionId));
        await tx.update(connectionGrants).set({ credentialSecretRefs: [secretRef(firstId)], updatedAt: new Date() })
          .where(and(eq(connectionGrants.connectionId, connectionId), eq(connectionGrants.kind, "organization"),
            eq(connectionGrants.isDefault, true), eq(connectionGrants.status, "active")));
      });
      return checked;
    }

    it.each([
      ["health check", "shared"], ["health check", "per_user_with_fallback"],
      ["catalog refresh", "shared"], ["catalog refresh", "per_user_with_fallback"],
    ] as const)("(%s, %s) the check judges the connection and grant as edited: it answers 200, stores no failure, and sends the key the edit left", async (check, policy) => {
      const company = await createCompany(db);
      const remote = await startRecordingMcpServer();
      try {
        const { connection, first, authorization } = await connectionWithTwoHeaders(company.id, remote.url, policy);
        await expectHealthSendsWith(connection.id, remote, { authorization });
        const before = remote.requestCount();
        const route = check === "health check" ? "health-check" : "catalog/refresh";
        const checked = await overtakenByAnEdit(connection.id, first.id,
          () => onAnotherServer((server) => request(toolAccessApp(server)).post(`/api/tool-connections/${connection.id}/${route}`).send({})));
        const row = await connectionRow(db, connection.id);
        const sent = remote.requestsSince(before);
        expect({
          check: checked.status,
          code: checked.status === 200 ? null : (checked.body?.details?.code ?? checked.body?.code ?? null),
          healthStatus: row.healthStatus,
          sentTheKeyLeft: sent.length > 0 && sent.every((entry) => carries(entry, { authorization }) && entry.headers["x-extra-key"] === undefined),
        }).toEqual({ check: 200, code: null, healthStatus: "ok", sentTheKeyLeft: true });
      } finally {
        await remote.close();
      }
    });
  });

  // The header's name and prefix and the server's URL are on the connection
  // row; the key is in the grant. An edit that keeps the header's path leaves
  // no missing ref to notice, so a check that took the row from before the
  // edit and the key from after it would use a request nobody configured: a
  // new key under an old header, or at the old server. Section 29 holds the
  // check as section 28 does, and the edit's writes, its binding included,
  // commit meanwhile. A connection that had a key keeps its address, so in
  // section 30 the connection starts without one, and the edit sets another
  // address and its first key, where a sign-in keeps its access token.
  describe("29 and 30: a check that an edit overtakes where the header keeps its path", () => {
    async function overtakenBy<T>(check: () => PromiseLike<T>, writes: (tx: Pick<Db, "execute" | "update">) => Promise<unknown>) {
      let checked!: Promise<T>;
      await db.transaction(async (tx) => {
        await tx.execute(sql`lock table tool_applications in access exclusive mode`);
        checked = Promise.resolve(check());
        await untilLockWaiters(1);
        await writes(tx);
      });
      return checked;
    }

    // What an edit naming another secret on the header stores: both lists, the
    // default organization grant and the binding.
    async function storeHeader(tx: Pick<Db, "execute" | "update">, connectionId: string, header: ReturnType<typeof headerRef>, previousId: string) {
      await tx.update(toolConnections).set({
        credentialRefs: [header], credentialSecretRefs: [secretRef(header.secretId)], updatedAt: new Date(),
      }).where(eq(toolConnections.id, connectionId));
      await tx.update(connectionGrants).set({ credentialSecretRefs: [secretRef(header.secretId)], updatedAt: new Date() })
        .where(and(eq(connectionGrants.connectionId, connectionId), eq(connectionGrants.kind, "organization"),
          eq(connectionGrants.isDefault, true), eq(connectionGrants.status, "active")));
      await tx.update(companySecretBindings).set({ secretId: header.secretId })
        .where(and(eq(companySecretBindings.targetId, connectionId), eq(companySecretBindings.secretId, previousId)));
    }

    const checks = (["health-check", "catalog/refresh"] as const)
      .flatMap((route) => (["shared", "per_user_with_fallback"] as const).map((policy) => [route, policy] as const));

    const shapes = {
      "prefix": { header: (id: string) => headerRef(id, HEADER_PATH, "Authorization", "Token "), sent: { authorization: "Token new", "x-api-key": null } },
      "header name": { header: (id: string) => headerRef(id, HEADER_PATH, "X-Api-Key", null), sent: { authorization: null, "x-api-key": "new" } },
    } as const;

    it.each((["prefix", "header name"] as const).flatMap((shape) => checks.map((row) => [shape, ...row] as const)))("29 (%s and secret, %s, %s): every request the check makes carries the edited header with the edited key, and it answers 200", async (shape, route, policy) => {
      const company = await createCompany(db);
      const oldKey = synthetic(), newKey = synthetic();
      const label = (value: unknown) => typeof value === "string" ? value.replaceAll(oldKey, "old").replaceAll(newKey, "new") : null;
      const used = (headers: Record<string, unknown>) => ({ authorization: label(headers.authorization), "x-api-key": label(headers["x-api-key"]) });
      const configured: unknown[] = [{ authorization: "Bearer old", "x-api-key": null }, shapes[shape].sent];
      const remote = await startRecordingMcpServer((headers) => configured.some((entry) => isDeepStrictEqual(entry, used(headers))));
      try {
        const first = await createSecretThroughRoute(db, company.id, oldKey);
        const second = await createSecretThroughRoute(db, company.id, newKey);
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url }, credentialPolicy: policy, credentialRefs: [headerRef(first.id)], credentialSecretRefs: [secretRef(first.id)],
        });
        const run = (server: Db = db) => request(toolAccessApp(server)).post(`/api/tool-connections/${connection.id}/${route}`).send({});
        expect((await run()).status).toBe(200);
        const before = remote.requestCount();
        const checked = await overtakenBy(() => onAnotherServer((server) => run(server)),
          (tx) => storeHeader(tx, connection.id, shapes[shape].header(second.id), first.id));
        const requests = remote.requestsSince(before).map((entry) => used(entry.headers));
        expect({
          check: checked.status, code: checked.body?.details?.code ?? checked.body?.code ?? null,
          healthStatus: (await connectionRow(db, connection.id)).healthStatus,
          requests: requests.filter((entry, index) => requests.findIndex((other) => isDeepStrictEqual(other, entry)) === index),
        }).toEqual({ check: 200, code: null, healthStatus: "ok", requests: [shapes[shape].sent] });
      } finally {
        await remote.close();
      }
    });

    it.each(checks)("30 (server URL and first key, %s, %s): the old server receives nothing, the new one the edited key, and the check answers 200", async (route, policy) => {
      const company = await createCompany(db);
      const newKey = synthetic();
      const oldServer = await startRecordingMcpServer(), newServer = await startRecordingMcpServer();
      const keys = (entries: RecordedRequest[]) => [...new Set(entries.map((entry) => String(entry.headers.authorization ?? null).replaceAll(newKey, "new")))];
      try {
        const secret = await createSecretThroughRoute(db, company.id, newKey);
        const connection = await createConnectionThroughRoute(db, company.id, { authKind: "oauth", config: { url: oldServer.url }, credentialPolicy: policy });
        const run = (server: Db = db) => request(toolAccessApp(server)).post(`/api/tool-connections/${connection.id}/${route}`).send({});
        expect((await run()).status).toBe(200);
        const before = oldServer.requestCount();
        const edits: number[] = [];
        const checked = await run(readingAcross(db, { reader: "check", copied: false, between: async () => {
          edits.push((await patchConnection(db, connection.id, moveWithFirstKey(newServer.url, secret.id, "token"))).status);
        } }));
        expect({
          edits, check: checked.status, code: checked.body?.details?.code ?? checked.body?.code ?? null,
          healthStatus: (await connectionRow(db, connection.id)).healthStatus,
          oldServer: keys(oldServer.requestsSince(before)), newServer: keys(newServer.requestsSince(0)),
        }).toEqual({ edits: [200], check: 200, code: null, healthStatus: "ok", oldServer: [], newServer: ["Bearer new"] });
      } finally {
        await oldServer.close();
        await newServer.close();
      }
    });
  });

  // A check whose sign-in token the server refuses refreshes it and lists
  // again. The refresh is a request of its own, long enough for an edit to
  // arrive during it. A signed-in connection keeps its address, so an edit that
  // names another server is refused, and the refreshed token goes only to the
  // server the sign-in was made for. The edit arrives while the sign-in
  // service answers the refresh.
  describe("31: an edit that arrives while a check refreshes a refused sign-in token", () => {
    it.each((["health-check", "catalog/refresh"] as const)
      .flatMap((route) => (["shared", "per_user_with_fallback"] as const).map((policy) => [route, policy] as const)))("(server URL, %s, %s) the edit answers 409, and only the server signed in to receives the refreshed token", async (route, policy) => {
      const company = await createCompany(db);
      await db.insert(companyMemberships).values({
        companyId: company.id, principalType: "user", principalId: BOARD_USER, status: "active", membershipRole: "admin",
      });
      const newServer = await startRecordingMcpServer();
      let connectionId = "";
      let edited: { status: number; code: unknown } | null = null;
      const oldServer = await startOAuthMcpServer({
        onRefresh: async () => {
          const { config } = await connectionRow(db, connectionId);
          const response = await patchConnection(db, connectionId, { config: { ...config, url: newServer.url } });
          edited = { status: response.status, code: response.body?.details?.code ?? response.body?.code ?? null };
        },
      });
      try {
        const app = toolAccessApp(db);
        const connected = await request(app).post(`/api/companies/${company.id}/tools/apps/connect`)
          .send({ link: `${oldServer.origin}/mcp`, name: `Signed in ${randomUUID()}`, grantKind: "organization" });
        expect(connected.status, JSON.stringify(connected.body?.error ?? null)).toBe(201);
        connectionId = connected.body.connectionId as string;
        const state = new URL(connected.body.auth.startUrl).searchParams.get("state");
        const completed = await request(app).get("/api/tools/oauth/callback").query({ state, code: "synthetic-code", iss: oldServer.origin });
        expect(completed.status, JSON.stringify(completed.body?.error ?? null)).toBe(200);
        const finished = await request(app).post(`/api/companies/${company.id}/tools/apps/${connectionId}/finish`)
          .send({ enabledCatalogEntryIds: completed.body.catalog.map((entry: { id: string }) => entry.id), askFirstCatalogEntryIds: [], access: "all_agents" });
        expect(finished.status, JSON.stringify(finished.body?.error ?? null)).toBe(200);
        if (policy !== "shared") expect((await patchConnection(db, connectionId, { credentialPolicy: policy })).status).toBe(200);

        oldServer.refuseIssuedTokens();
        const checked = await request(app).post(`/api/tool-connections/${connectionId}/${route}`).send({});
        expect({
          edited, check: checked.status, code: checked.body?.details?.code ?? checked.body?.code ?? null, refreshes: oldServer.refreshes(),
          signedInServerReceivedRefreshedToken: oldServer.receivedRefreshedToken(), otherServer: newServer.requestCount(),
        }).toEqual({
          edited: { status: 409, code: "credential_destination_changed" }, check: 200, code: null, refreshes: 1,
          signedInServerReceivedRefreshedToken: true, otherServer: 0,
        });
      } finally {
        await oldServer.close();
        await newServer.close();
      }
    });
  });

  // A check records what it learned on the connection when its request is
  // over. An edit that commits while the server is still answering has stored
  // another URL and the connection's first key by then: recording must leave
  // both in place. Putting the earlier URL back beside the key would make the
  // next request carry that key to the server the edit replaced.
  describe("32: an edit that commits while the server answers a check", () => {
    it.each((["accepts the request", "asks for a sign-in"] as const).flatMap((answer) => (["health-check", "catalog/refresh"] as const)
      .flatMap((route) => (["shared", "per_user_with_fallback"] as const).map((policy) => [answer, route, policy] as const))))("(the server %s, %s, %s) the edit keeps its URL and key, and the next check uses both", async (answer, route, policy) => {
      const company = await createCompany(db);
      const newKey = synthetic();
      const label = (value: unknown) => String(value ?? null).replaceAll(newKey, "new");
      let edit: (() => Promise<number>) | null = null;
      let edited: number | null = null;
      const editOnce = async () => {
        const run = edit;
        edit = null;
        if (run) edited = await run();
        return true;
      };
      const newServer = await startRecordingMcpServer();
      const accepting = answer === "accepts the request" ? await startRecordingMcpServer(editOnce) : null;
      const refusing = accepting ? null : await startOAuthMcpServer({ onMcp: editOnce });
      const oldUrl = accepting?.url ?? `${refusing!.origin}/mcp`;
      const oldServerKeys = () => [...new Set((accepting ? accepting.requestsSince(0).map((entry) => entry.headers.authorization) : refusing!.authorizations()).map(label))];
      try {
        const secret = await createSecretThroughRoute(db, company.id, newKey);
        const connection = await createConnectionThroughRoute(db, company.id, { config: { url: oldUrl }, credentialPolicy: policy });
        const run = () => request(toolAccessApp(db)).post(`/api/tool-connections/${connection.id}/${route}`).send({});
        // A connection's first health check also saves the protocol the two agree on. A catalog
        // refresh runs with that on record, as on any connection in use.
        if (accepting && route === "catalog/refresh") expect((await run()).status).toBe(200);
        edit = async () => (await patchConnection(db, connection.id, moveWithFirstKey(newServer.url, secret.id))).status;
        await run();
        const stored = await connectionRow(db, connection.id);
        const next = await run();
        expect({
          edited, config: stored.config.url, transportConfig: stored.transportConfig.url,
          secretIds: stored.credentialSecretRefs.map((ref) => ref.secretId), next: next.status,
          oldServer: oldServerKeys(), newServer: [...new Set(newServer.requestsSince(0).map((entry) => label(entry.headers.authorization)))],
        }).toEqual({
          edited: 200, config: newServer.url, transportConfig: newServer.url, secretIds: [secret.id], next: 200,
          oldServer: ["null"], newServer: ["Bearer new"],
        });
      } finally {
        await (accepting ?? refusing!).close();
        await newServer.close();
      }
    });
  });

  const policies = ["shared", "per_user_with_fallback"] as const;

  // A connection keeps the address its key was saved for: moving it is refused
  // while it, or anyone's grant on it, holds a key.
  describe("33: an edit that moves a connection's address while it holds a key", () => {
    it.each((["config.url and key", "transportConfig.url and key", "config.url"] as const).flatMap((what) => policies.map((policy) => [what, policy] as const)))("(%s, %s) answers 409 and stores nothing, and the key keeps going to its own server", async (what, policy) => {
      const company = await createCompany(db);
      const oldKey = synthetic(), newKey = synthetic();
      const oldServer = await startRecordingMcpServer(), newServer = await startRecordingMcpServer();
      try {
        const first = await createSecretThroughRoute(db, company.id, oldKey);
        const second = await createSecretThroughRoute(db, company.id, newKey);
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: oldServer.url }, credentialPolicy: policy, credentialRefs: [headerRef(first.id)], credentialSecretRefs: [secretRef(first.id)],
        });
        await expectRefreshSendsWith(db, connection.id, oldServer, { authorization: oldKey });
        const before = await wholeState(connection.id, [first.id, second.id]);
        const moved = await patchConnection(db, connection.id, {
          ...(what === "transportConfig.url and key" ? { transportConfig: { url: newServer.url } } : { config: { url: newServer.url } }),
          ...(what === "config.url" ? {} : { credentialRefs: [headerRef(second.id)], credentialSecretRefs: [secretRef(second.id)] }),
        });
        expect({ status: moved.status, code: moved.body?.details?.code ?? moved.body?.code }).toEqual({ status: 409, code: "credential_destination_changed" });
        expect(await wholeState(connection.id, [first.id, second.id])).toEqual(before);
        await expectCallSucceedsWith(db, company.id, connection.id, oldServer, { authorization: oldKey });
        expect(newServer.requestCount()).toBe(0);
      } finally {
        await oldServer.close();
        await newServer.close();
      }
    });
  });

  // An agent call reads the connection, then the grant's key. A connection that
  // never had a key can get another address and its first key between the two,
  // by an edit, or by setting it up again with a sign-in at the other address.
  // The key stands where a sign-in keeps its access token, so the call finds it
  // on the grant although its copy of the connection asks for none. It holds
  // the earlier address with the later key: it is refused before anything goes
  // out, and it says nothing about the connection's health, which is fine.
  describe("34: a connection that moves to another address inside one agent call", () => {
    it.each((["an edit", "setting it up again"] as const).flatMap((change) => policies.map((policy) => [change, policy] as const)))("(%s, %s) the call is refused, neither server receives a request, the health stays as it was, and the next call carries the first key to the new server", async (change, policy) => {
      const company = await createCompany(db);
      await db.insert(companyMemberships).values({
        companyId: company.id, principalType: "user", principalId: BOARD_USER, status: "active", membershipRole: "admin",
      });
      const oldServer = await startRecordingMcpServer();
      const edited = change === "an edit" ? await startRecordingMcpServer() : null;
      const signedInTo = edited ? null : await startOAuthMcpServer({ tool: "kv_set" });
      const newServer = {
        url: edited?.url ?? `${signedInTo!.origin}/mcp`, key: signedInTo?.accessToken ?? synthetic(),
        received: (): unknown[] => edited ? edited.requestsSince(0).map((entry) => entry.headers.authorization) : signedInTo!.authorizations(),
      };
      const keys = (received: unknown[]) => [...new Set(received.map((value) => String(value ?? null).replaceAll(newServer.key, "first")))];
      const oldServerSince = (count: number) => keys(oldServer.requestsSince(count).map((entry) => entry.headers.authorization));
      const health = async (id: string) => {
        const { healthStatus, healthMessage, healthCheckedAt, lastError, status, enabled } = await connectionRow(db, id);
        return { healthStatus, healthMessage, healthCheckedAt, lastError, status, enabled };
      };
      try {
        const secret = await createSecretThroughRoute(db, company.id, newServer.key);
        const name = `Moving connection ${randomUUID()}`;
        const connection = await createConnectionThroughRoute(db, company.id, { name, config: { url: oldServer.url }, credentialPolicy: policy });
        expect((await refreshCatalog(db, connection.id)).status).toBe(200);
        const gap: Gap = { reader: "agent call", copied: false, between: null };
        const call = await prepareAgentCall(db, company.id, connection.id, readingAcross(db, gap));

        const app = toolAccessApp(db);
        const changes: number[] = [];
        let left: Awaited<ReturnType<typeof health>> | null = null, catalog: Array<{ id: string }> = [];
        const from = { old: oldServer.requestCount(), new: 0 };
        gap.copied = false;
        gap.between = async () => {
          if (edited) changes.push((await patchConnection(db, connection.id, moveWithFirstKey(newServer.url, secret.id, "token"))).status);
          else {
            const connected = await request(app).post(`/api/companies/${company.id}/tools/apps/connect`)
              .send({ reconnectConnectionId: connection.id, link: newServer.url, name, grantKind: "organization" });
            const state = new URL(connected.body.auth.startUrl).searchParams.get("state");
            const completed = await request(app).get("/api/tools/oauth/callback").query({ state, code: "synthetic-code", iss: signedInTo!.origin });
            changes.push(connected.status, completed.status);
            catalog = completed.body.catalog;
          }
          left = await health(connection.id);
          from.new = newServer.received().length;
        };
        const refused = await call();
        const received = { oldServer: oldServerSince(from.old), newServer: keys(newServer.received().slice(from.new)) };
        const kept = await health(connection.id);
        const onGrant = (await defaultOrganizationGrant(db, connection.id)).credentialSecretRefs.some((ref) => ref.configPath === TOKEN_PATH);

        if (signedInTo) {
          const finished = await request(app).post(`/api/companies/${company.id}/tools/apps/${connection.id}/finish`)
            .send({ enabledCatalogEntryIds: catalog.map((entry) => entry.id), askFirstCatalogEntryIds: [], access: "all_agents" });
          expect(finished.status, JSON.stringify(finished.body?.error ?? null)).toBe(200);
        }
        const next = { old: oldServer.requestCount(), new: newServer.received().length };
        const again = await call({ key: "alpha", value: "two" });
        expect({
          changes, onGrant, call: { status: refused.status, code: refused.body?.reasonCode ?? null }, received, kept,
          next: { status: again.status, oldServer: oldServerSince(next.old), newServer: keys(newServer.received().slice(next.new)) },
        }).toEqual({
          changes: edited ? [200] : [201, 200], onGrant: true, call: { status: 422, code: "credential_destination_changed" },
          received: { oldServer: [], newServer: [] }, kept: left,
          next: { status: 200, oldServer: [], newServer: ["Bearer first"] },
        });
        // The connection is fine: the answer asks for another try, not for a new set-up.
        const answer = JSON.stringify(refused.body);
        expect(answer).toMatch(/address changed during the call/);
        expect(answer).toMatch(/[Tt]ry again/);
        expect(answer).not.toMatch(/Add the app again|setupUrl/);
      } finally {
        await oldServer.close();
        await edited?.close();
        await signedInTo?.close();
      }
    });
  });

  // The check in section 34 reads the address after the key. That is enough
  // only if a grant never names a key before the connection names the address
  // it belongs with. A deferred trigger runs as each write of a grant
  // commits, and records the grant's refs with the connection's address as a
  // reader finds them from then on.
  describe("35: a first key and a new address, in the order a reader can find them", () => {
    it.each((["an edit", "setting it up again"] as const).flatMap((change) => policies.map((policy) => [change, policy] as const)))("(%s, %s) the grant names the key only once the connection names the new address", async (change, policy) => {
      const company = await createCompany(db);
      await db.insert(companyMemberships).values({
        companyId: company.id, principalType: "user", principalId: BOARD_USER, status: "active", membershipRole: "admin",
      });
      const oldServer = await startRecordingMcpServer(), newServer = await startRecordingMcpServer();
      try {
        const secret = await createSecretThroughRoute(db, company.id, synthetic());
        const name = `Moving connection ${randomUUID()}`;
        const connection = await createConnectionThroughRoute(db, company.id, { name, config: { url: oldServer.url }, credentialPolicy: policy });
        await db.execute(sql.raw(`create table grant_commits (id serial primary key, connection_id uuid, url text, refs jsonb)`));
        await db.execute(sql.raw(`create function record_grant_commit() returns trigger language plpgsql as $$ begin
          insert into grant_commits (connection_id, url, refs) select c.id, c.config->>'url', new.credential_secret_refs from tool_connections c where c.id = new.connection_id;
          return null; end $$`));
        await db.execute(sql.raw(`create constraint trigger record_grant_commit after insert or update on connection_grants
          deferrable initially deferred for each row execute function record_grant_commit()`));
        const moved = change === "an edit"
          ? await patchConnection(db, connection.id, moveWithFirstKey(newServer.url, secret.id))
          : await request(toolAccessApp(db)).post(`/api/companies/${company.id}/tools/apps/connect`).send({
            reconnectConnectionId: connection.id, link: newServer.url, name, credentialValues: { [HEADER_PATH]: synthetic() },
          });
        expect(moved.status, JSON.stringify(moved.body?.error ?? null)).toBe(change === "an edit" ? 200 : 201);
        const commits = await db.execute(sql`select url, refs from grant_commits where connection_id = ${connection.id} order by id`) as unknown as Array<{ url: string; refs: Array<{ secretId: string }> }>;
        const withKey = commits.filter(({ refs }) => refs.length > 0);
        expect(withKey.length).toBeGreaterThan(0);
        expect(withKey.map(({ url }) => url)).toEqual(withKey.map(() => newServer.url));
      } finally {
        await db.execute(sql.raw(`drop trigger if exists record_grant_commit on connection_grants`));
        await db.execute(sql.raw(`drop function if exists record_grant_commit()`));
        await db.execute(sql.raw(`drop table if exists grant_commits`));
        await oldServer.close();
        await newServer.close();
      }
    });
  });

  // A rename also writes the settings it read before it took the connection's
  // lock. When a connection without a key has moved meanwhile, those settings
  // name the earlier address: the rename is refused rather than put that
  // address back beside the first key. A connection that holds a key stays at
  // its address and can get another key there: the rename then succeeds, and
  // writes no credential, so it does not put the earlier key back.
  describe("36: a rename that overlaps an edit of the address or the key", () => {
    it.each((["the connection holds a key", "the connection holds no key"] as const).flatMap((start) => policies.map((policy) => [start, policy] as const)))("(%s, %s) the connection keeps the address and the key the edit left, and the next call carries that key to that address only", async (start, policy) => {
      const company = await createCompany(db);
      const newKey = synthetic();
      const oldServer = await startRecordingMcpServer(), newServer = await startRecordingMcpServer();
      try {
        const held = start === "the connection holds a key";
        const first = await createSecretThroughRoute(db, company.id, synthetic());
        const second = await createSecretThroughRoute(db, company.id, newKey);
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: oldServer.url }, credentialPolicy: policy,
          credentialRefs: held ? [headerRef(first.id)] : [], credentialSecretRefs: held ? [secretRef(first.id)] : [],
        });
        const [server, other] = held ? [oldServer, newServer] : [newServer, oldServer];
        const edit = held ? { credentialRefs: [headerRef(second.id)], credentialSecretRefs: [secretRef(second.id)] } : moveWithFirstKey(server.url, second.id);
        const edits: number[] = [];
        const renamed = await patchConnection(readingAcross(db, { reader: "edit", copied: false, between: async () => {
          edits.push((await patchConnection(db, connection.id, edit)).status);
        } }), connection.id, { name: `Renamed ${randomUUID()}` });
        const stored = await connectionRow(db, connection.id);
        expect({
          edits, renamed: renamed.status, code: renamed.body?.details?.code ?? renamed.body?.code ?? null,
          url: stored.config.url, transportUrl: stored.transportConfig.url, secretIds: stored.credentialSecretRefs.map((ref) => ref.secretId),
        }).toEqual({
          edits: [200], renamed: held ? 200 : 409, code: held ? null : "credential_destination_changed",
          url: server.url, transportUrl: server.url, secretIds: [second.id],
        });
        const before = other.requestCount();
        await expectRefreshSendsWith(db, connection.id, server, { authorization: newKey });
        await expectCallSucceedsWith(db, company.id, connection.id, server, { authorization: newKey });
        expect(other.requestsSince(before)).toEqual([]);
      } finally {
        await oldServer.close();
        await newServer.close();
      }
    });
  });

  // A connection made without a secret and narrowed to one person gets its
  // keys by an edit afterwards. They reach its organization grant, which stays
  // narrowed: that person's call carries all of them, and nobody else's goes out.
  describe("37: keys an edit puts on a connection after it is narrowed to one person", () => {
    const LINK_HEADERS = [["cf-access-client-id", null], ["cf-access-client-secret", null], ["authorization", "Bearer "]] as const;
    it.each(["one edit", "refs, then headers", "headers only"] as const)("(%s) the grant takes all three, the person's call answers 200 with them, and any other caller's answers 403", async (order) => {
      const company = await createCompany(db);
      const [person, other] = [`person-${randomUUID()}`, `other-${randomUUID()}`];
      await db.insert(companyMemberships).values([BOARD_USER, person, other].map((principalId) => ({
        companyId: company.id, principalType: "user" as const, principalId, status: "active" as const,
        membershipRole: principalId === BOARD_USER ? "admin" as const : "operator" as const,
      })));
      const remote = await startRecordingMcpServer();
      try {
        const values = LINK_HEADERS.map(() => synthetic());
        const secrets: Array<{ id: string }> = [];
        for (const value of values) secrets.push(await createSecretThroughRoute(db, company.id, value));
        const refs = LINK_HEADERS.map(([key], index) => secretRef(secrets[index]!.id, `headers.${key}`));
        const headers = LINK_HEADERS.map(([key, prefix], index) => headerRef(secrets[index]!.id, `headers.${key}`, key, prefix));
        const connection = await createConnectionThroughRoute(db, company.id, {
          credentialPolicy: "shared", status: "draft", enabled: false, config: { url: remote.url, quarantineNewEntries: true },
        });
        const grant = await defaultOrganizationGrant(db, connection.id);
        const narrowed = await request(toolAccessApp(db)).put(`/api/tool-connections/${connection.id}/grants/${grant.id}/members`).send({ memberUserIds: [person] });
        expect(narrowed.status, JSON.stringify(narrowed.body?.error ?? null)).toBe(200);
        const held = async () => {
          const { credentialSecretRefs } = await defaultOrganizationGrant(db, connection.id);
          return refs.filter((ref) => credentialSecretRefs.some((entry) => entry.configPath === ref.configPath && entry.secretId === ref.secretId)).length;
        };
        expect(await held()).toBe(0);
        const edits = order === "one edit" ? [{ credentialSecretRefs: refs, credentialRefs: headers }]
          : order === "refs, then headers" ? [{ credentialSecretRefs: refs }, { credentialRefs: headers }] : [{ credentialRefs: headers }];
        for (const edit of edits) expect((await patchConnection(db, connection.id, edit)).status).toBe(200);
        expect(await held()).toBe(3);

        expect((await refreshCatalog(db, connection.id)).status).toBe(200);
        const catalog = await request(toolAccessApp(db)).get(`/api/tool-connections/${connection.id}/catalog`);
        const team = await db.insert(agents).values(["person", "other", "nobody"].map((name) => ({
          companyId: company.id, name: `${name} ${randomUUID()}`, role: "engineer", adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {},
        }))).returning();
        const finished = await request(toolAccessApp(db)).post(`/api/companies/${company.id}/tools/apps/${connection.id}/finish`).send({
          enabledCatalogEntryIds: ((catalog.body.catalog ?? catalog.body) as Array<{ id: string }>).map((entry) => entry.id), askFirstCatalogEntryIds: [], access: { agentIds: team.map((agent) => agent.id) },
        });
        expect(finished.status, JSON.stringify(finished.body?.error ?? null)).toBe(200);

        const calls: Record<string, unknown> = {};
        for (const [index, [who, userId]] of ([["person", person], ["other", other], ["nobody", null]] as const).entries()) {
          const before = remote.requestCount();
          const response = await (await prepareAgentCall(db, company.id, connection.id, db, { agent: team[index]!, responsibleUserId: userId }))();
          const sent = remote.requestsSince(before);
          calls[who] = {
            status: response.status, code: response.status === 200 ? null : response.body?.reasonCode ?? null, received: sent.length > 0,
            withAllThree: sent.every((entry) => LINK_HEADERS.every(([key, prefix], position) => entry.headers[key] === `${prefix ?? ""}${values[position]}`)),
          };
        }
        expect(calls).toEqual({
          person: { status: 200, code: null, received: true, withAllThree: true },
          other: { status: 403, code: "grant_audience_denied", received: false, withAllThree: true },
          nobody: { status: 403, code: "grant_audience_denied", received: false, withAllThree: true },
        });
      } finally {
        await remote.close();
      }
    });
  });

  // Refreshing Railway's actions ends with a write of its own: whether the
  // direct Railway API answers. An edit that commits while Railway is still
  // answering keeps what it stored: another key at the same address, and the
  // settings it sent with it.
  describe("38: an edit that commits while Railway answers a refresh", () => {
    it.each((["health-check", "catalog/refresh"] as const).flatMap((route) => policies.map((policy) => [route, policy] as const)))("(%s, %s) the connection keeps the edited settings and key, and the next check uses that key", async (route, policy) => {
      const company = await createCompany(db);
      const oldKey = synthetic(), newKey = synthetic();
      const label = (entries: RecordedRequest[]) => [...new Set(entries.map((entry) => String(entry.headers.authorization ?? null).replaceAll(oldKey, "old").replaceAll(newKey, "new")))];
      let edit: (() => Promise<void>) | null = null;
      // The edit commits while Railway answers which workspaces it has, the last request before the check saves that answer.
      const railway = await startRecordingMcpServer(async (_headers, method) => {
        const run = method === "tools/call" ? edit : null;
        if (run) edit = null;
        await run?.();
        return true;
      });
      const railwayUrl = "https://mcp.railway.com";
      // Every request to Railway goes to the local server that stands in for it.
      const app = boardApp(toolAccessRoutes(db, {
        remoteHttpEndpointLookup: async () => [{ address: "203.0.113.7", family: 4 }],
        remoteHttpRequest: (url, init) => fetch(new URL(url).hostname.endsWith(".railway.com") ? railway.url : url, init),
      }));
      try {
        const first = await createSecretThroughRoute(db, company.id, oldKey);
        const second = await createSecretThroughRoute(db, company.id, newKey);
        const created = await request(app).post(`/api/companies/${company.id}/tools/connections`).send({
          name: `Railway ${randomUUID()}`, transport: "mcp_remote", authKind: "oauth", status: "active", enabled: true, credentialPolicy: policy,
          config: { url: railwayUrl, sourceTemplateKey: "railway", connectionMethodKey: "mcp-oauth" },
          credentialRefs: [headerRef(first.id)], credentialSecretRefs: [secretRef(first.id)],
        });
        expect(created.status, JSON.stringify(created.body)).toBe(201);
        const connectionId = created.body.id as string;
        const edits: number[] = [];
        const headerPolicy = { sessionHeader: `edited-${randomUUID()}` };
        edit = async () => {
          const { config } = await connectionRow(db, connectionId);
          edits.push((await patchConnection(db, connectionId, {
            config: { ...config, headerPolicy }, credentialRefs: [headerRef(second.id)], credentialSecretRefs: [secretRef(second.id)],
          })).status);
        };
        await request(app).post(`/api/tool-connections/${connectionId}/${route}`).send({});
        const stored = await connectionRow(db, connectionId);
        const before = railway.requestCount();
        const next = await request(app).post(`/api/tool-connections/${connectionId}/${route}`).send({});
        expect({
          edits, config: stored.config.headerPolicy, transportConfig: stored.transportConfig.headerPolicy, status: stored.config.railwayApiStatus,
          secretIds: stored.credentialSecretRefs.map((ref) => ref.secretId), next: next.status, railway: label(railway.requestsSince(before)),
        }).toEqual({
          edits: [200], config: headerPolicy, transportConfig: headerPolicy, status: "unavailable",
          secretIds: [second.id], next: 200, railway: ["Bearer new"],
        });
      } finally {
        await railway.close();
      }
    });
  });

  // Cognee's address is a saved value beside its key, and a reconnect replaces
  // the two together. Wherever the reconnect lands among a request's reads,
  // each key goes only to the tenant it was entered with.
  describe("39: a Cognee reconnect that commits between the reads of one request", () => {
    it.each(["agent call", "health-check", "catalog/refresh"] as const)("(%s) every request carries a key to the tenant that key was entered for", async (reader) => {
      const company = await createCompany(db);
      await db.insert(companyMemberships).values({
        companyId: company.id, principalType: "user", principalId: BOARD_USER, status: "active", membershipRole: "admin",
      });
      await instanceSettingsService(db).updateExperimental({ enableMemoryConnectors: true });
      // Each tenant is a local server of its own, which writes down the key of every request it gets.
      const tenants: Array<{ host: string; key: string; server: Awaited<ReturnType<typeof startAnsweringServer>> }> = [];
      const sent: string[] = [];
      const nextTenant = async () => {
        const position = tenants.length;
        const server = await startAnsweringServer(200, "[]", (headers) => {
          sent.push(`tenant ${position} with key ${tenants.findIndex((tenant) => tenant.key === headers["x-api-key"])}`);
        });
        tenants.push({ host: `t${randomUUID().slice(0, 8)}.aws.cognee.ai`, key: synthetic(), server });
        return { "env.COGNEE_BASE_URL": `https://${tenants[position]!.host}`, "env.COGNEE_API_KEY": tenants[position]!.key };
      };
      const options = {
        remoteHttpEndpointLookup: async () => [{ address: "203.0.113.7", family: 4 as const }],
        remoteHttpRequest: async (url: string, init: RequestInit) => {
          const { hostname, pathname, search } = new URL(url);
          return fetch(new URL(`${pathname}${search}`, tenants.find((tenant) => tenant.host === hostname)!.server.url), init);
        },
      };
      const app = (server: Db) => boardApp(toolAccessRoutes(server, options));
      try {
        const connected = await request(app(db)).post(`/api/companies/${company.id}/tools/apps/connect`)
          .send({ galleryKey: "cognee", name: `Cognee ${randomUUID()}`, grantKind: "organization", credentialValues: await nextTenant() });
        expect(connected.status, JSON.stringify(connected.body?.error ?? null)).toBe(201);
        const connectionId = connected.body.connectionId as string;
        const catalog = await request(app(db)).get(`/api/tool-connections/${connectionId}/catalog`);
        const finished = await request(app(db)).post(`/api/companies/${company.id}/tools/apps/${connectionId}/finish`).send({
          enabledCatalogEntryIds: ((catalog.body.catalog ?? catalog.body) as Array<{ id: string }>).map((entry) => entry.id), askFirstCatalogEntryIds: [], access: "all_agents",
        });
        expect(finished.status, JSON.stringify(finished.body?.error ?? null)).toBe(200);

        const gap: Gap = { reader: reader === "agent call" ? "agent call" : "check", copied: false, between: null };
        const overtaken = readingAcross(db, gap);
        const call = reader === "agent call"
          ? await prepareAgentCall(db, company.id, connectionId, overtaken, { tool: "recall", gatewayOptions: options }) : null;
        const statuses: number[] = [];
        for (let reads = 0, landed = true; landed && reads < 40; reads += 1) {
          Object.assign(gap, { copied: false, reads, between: async () => {
            statuses.push((await request(app(db)).post(`/api/tool-connections/${connectionId}/reconnect`).send({ credentialValues: await nextTenant() })).status);
          } });
          await (call ? call({ query: `synthetic ${reads}` }) : request(app(overtaken)).post(`/api/tool-connections/${connectionId}/${reader}`).send({}));
          landed = gap.between === null;
        }
        // The reconnect landed at several places, and once every read had passed it no longer did.
        expect(statuses.length).toBeGreaterThan(2);
        expect(statuses.every((status) => status === 200)).toBe(true);
        expect(sent.length).toBeGreaterThan(statuses.length);
        expect(sent.filter((entry) => { const [, tenant, , , key] = entry.split(" "); return tenant !== key; })).toEqual([]);
      } finally {
        await instanceSettingsService(db).updateExperimental({ enableMemoryConnectors: false });
        for (const { server } of tenants) await server.close();
      }
    });
  });

  // A completed sign-in lists the app's actions with the token it just got.
  // The connection can be removed and set up again at another address before
  // the listing starts: the token stays with the server it was issued for.
  describe("40: a sign-in whose connection moves before its actions are listed", () => {
    it.each(["user", "organization"] as const)("(a sign-in for the %s) the other server never receives the token", async (grantKind) => {
      const company = await createCompany(db);
      await db.insert(companyMemberships).values({
        companyId: company.id, principalType: "user", principalId: BOARD_USER, status: "active", membershipRole: "admin",
      });
      const signedInTo = await startOAuthMcpServer(), other = await startRecordingMcpServer();
      try {
        const app = toolAccessApp(db);
        const name = `Signed in ${randomUUID()}`;
        const connected = await request(app).post(`/api/companies/${company.id}/tools/apps/connect`)
          .send({ link: `${signedInTo.origin}/mcp`, name, grantKind });
        expect(connected.status, JSON.stringify(connected.body?.error ?? null)).toBe(201);
        const connectionId = connected.body.connectionId as string;
        const state = new URL(connected.body.auth.startUrl).searchParams.get("state");
        const changes: number[] = [];
        const gap: Gap = { reader: "listing", copied: true, between: async () => {
          changes.push((await request(app).delete(`/api/tool-connections/${connectionId}`)).status);
          changes.push((await request(app).post(`/api/companies/${company.id}/tools/apps/connect`)
            .send({ reconnectConnectionId: connectionId, link: other.url, name, grantKind, credentialValues: { [HEADER_PATH]: synthetic() } })).status);
        } };
        await request(toolAccessApp(readingAcross(db, gap))).get("/api/tools/oauth/callback").query({ state, code: "synthetic-code", iss: signedInTo.origin });
        expect(changes).toEqual([200, 201]);
        expect(other.requestCount()).toBeGreaterThan(0);
        expect(other.requestsSince(0).filter((entry) => entry.headers.authorization === `Bearer ${signedInTo.accessToken}`)).toHaveLength(0);
      } finally {
        await signedInTo.close();
        await other.close();
      }
    });
  });

  // A check starts again when an edit overtakes it before its request. It does
  // not do so for ever: a connection that changes every time is answered with
  // a conflict, and nothing is stored about its health.
  describe("41: a check that is overtaken every time", () => {
    it.each(["health-check", "catalog/refresh"] as const)("(%s) answers 409 and stores no health, and its server receives nothing", async (route) => {
      const company = await createCompany(db);
      const remote = await startRecordingMcpServer();
      try {
        const secret = await createSecretThroughRoute(db, company.id, synthetic());
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url }, credentialRefs: [headerRef(secret.id)], credentialSecretRefs: [secretRef(secret.id)],
        });
        expect((await refreshCatalog(db, connection.id)).status).toBe(200);
        const health = async () => {
          const { healthStatus, healthMessage, healthCheckedAt, lastError } = await connectionRow(db, connection.id);
          return { healthStatus, healthMessage, healthCheckedAt, lastError };
        };
        const before = { health: await health(), requests: remote.requestCount() };
        let edits = 0;
        const gap: Gap = { reader: "check", copied: false, between: null };
        const overtake = async () => {
          edits += 1;
          expect((await patchConnection(db, connection.id, { credentialRefs: [headerRef(secret.id, HEADER_PATH, "Authorization", `Edit ${edits} `)] })).status).toBe(200);
          if (edits < 60) gap.between = overtake;
        };
        gap.between = overtake;
        const checked = await request(toolAccessApp(readingAcross(db, gap))).post(`/api/tool-connections/${connection.id}/${route}`).send({});
        expect({ status: checked.status, code: checked.body?.details?.code ?? checked.body?.code ?? null, health: await health(), requests: remote.requestCount() })
          .toEqual({ status: 409, code: "connection_credentials_changed", ...before });
      } finally {
        await remote.close();
      }
    });

    // The same limit holds for edits between the connection and its grant, at the start or in the look before the key goes out.
    it.each((["checkHealth", "refreshCatalog"] as const).flatMap((step) => (["at its start", "before its request"] as const).flatMap((moment) => ([19, 20, "no end of"] as const).map((count) => [step, count, moment] as const))))("(%s) %s edits between its two reads %s: twenty end it with 409, and nothing is sent or stored", async (step, count, moment) => {
      const company = await createCompany(db);
      const remote = await startRecordingMcpServer();
      try {
        const keys = [synthetic(), synthetic()];
        const secrets = [await createSecretThroughRoute(db, company.id, keys[0]!), await createSecretThroughRoute(db, company.id, keys[1]!)];
        const naming = (which: number) => ({ credentialRefs: [headerRef(secrets[which]!.id, HEADER_PATH, "Authorization", `Key${which} `)], credentialSecretRefs: [secretRef(secrets[which]!.id)] });
        const connection = await createConnectionThroughRoute(db, company.id, { config: { url: remote.url }, ...naming(0) });
        const { healthStatus, healthCheckedAt } = await connectionRow(db, connection.id);
        let edits = 0, reads = 0, between = false;
        const overtaken = beforeWholeReads(db, async (table) => {
          if (table === toolConnections) between = true;
          if (table !== connectionGrants || !between) return;
          between = false;
          reads += 1;
          // Each start reads first at its start and then before its request.
          if (moment === "before its request" && reads % 2 === 1) return;
          if (count !== "no end of" && edits >= count) return;
          edits += 1;
          expect((await patchConnection(db, connection.id, naming(edits % 2))).status).toBe(200);
        });
        const before = remote.requestCount();
        const checked = toolAccessService(overtaken)[step]({ id: connection.id, companyId: company.id });
        const sent = () => remote.requestsSince(before).map((entry) => entry.headers.authorization);
        if (count === 19) {
          await checked;
          expect([...new Set(sent())]).toEqual([`Key1 ${keys[1]}`]);
          expect((await connectionRow(db, connection.id)).healthStatus).toBe("ok");
        } else {
          await expect(checked).rejects.toMatchObject({ status: 409, details: { code: "connection_credentials_changed" } });
          const after = await connectionRow(db, connection.id);
          expect({ sent: sent(), healthStatus: after.healthStatus, healthCheckedAt: after.healthCheckedAt }).toEqual({ sent: [], healthStatus, healthCheckedAt });
        }
        expect(edits).toBe(count === "no end of" ? 20 : count);
      } finally {
        await remote.close();
      }
    });
  });

  // A check and a refresh read the connection anew for each start, before a key
  // goes out and for the app's skills. Each of these reads names the company.
  describe("68: the reads of a check", () => {
    // Notes the condition of every read of a connection that a check makes with
    // its grant, and of the looks at their last writes before and after it.
    const noting = (client: any, conditions: string[]): Db => {
      let together = false;
      return new Proxy(client, {
        get(target, property) {
          if (property === "select") {
            return (fields?: Record<string, unknown>) => ({ from: (table: unknown) => {
              const query = target.select(fields).from(table);
              const look = Boolean(fields && "lastWrites" in fields);
              if (look) together = !together;
              if (!look && (!together || table !== toolConnections)) return query;
              const where = query.where.bind(query);
              query.where = (condition: unknown) => {
                const read = where(condition);
                conditions.push(read.toSQL().sql.split(" where ")[1] ?? "");
                return read;
              };
              return query;
            } });
          }
          const value = target[property];
          return typeof value === "function" ? value.bind(target) : value;
        },
      }) as Db;
    };

    it.each(["health-check", "catalog/refresh"] as const)("(%s) each names the company, also after an edit made it start again", async (route) => {
      const company = await createCompany(db);
      const remote = await startRecordingMcpServer();
      try {
        const [first, second] = [await createSecretThroughRoute(db, company.id, synthetic()), await createSecretThroughRoute(db, company.id, synthetic())];
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url }, credentialRefs: [headerRef(first.id)], credentialSecretRefs: [secretRef(first.id)],
        });
        const conditions: string[] = [];
        let edited = 0;
        const gap: Gap = { reader: "check", copied: false, between: async () => {
          edited = (await patchConnection(db, connection.id, { credentialRefs: [headerRef(second.id)], credentialSecretRefs: [secretRef(second.id)] })).status;
        } };
        const checked = await request(toolAccessApp(readingAcross(noting(db, conditions), gap))).post(`/api/tool-connections/${connection.id}/${route}`).send({});
        expect({ status: checked.status, edited }).toEqual({ status: 200, edited: 200 });
        // Two starts, and the look before the key goes out in each: every time one read between two looks.
        expect(conditions.length).toBeGreaterThanOrEqual(12);
        expect(conditions.filter((condition) => !condition.includes('"tool_connections"."id" = ') || !condition.includes('"tool_connections"."company_id" = '))).toEqual([]);
      } finally {
        await remote.close();
      }
    });

    // The edits land so that the connection and its grant look the same each time
    // they are read, and yet are from two different moments. Their last writes differ.
    it.each(["checkHealth", "refreshCatalog"] as const)("(%s) edits back and forth between its reads never mix one key with the other key's header", async (step) => {
      const company = await createCompany(db);
      const remote = await startRecordingMcpServer();
      try {
        const keys = { Old: synthetic(), New: synthetic() };
        const secrets = { Old: await createSecretThroughRoute(db, company.id, keys.Old), New: await createSecretThroughRoute(db, company.id, keys.New) };
        const naming = (which: keyof typeof keys) => ({
          credentialRefs: [headerRef(secrets[which].id, HEADER_PATH, "Authorization", `${which} `)], credentialSecretRefs: [secretRef(secrets[which].id)],
        });
        const connection = await createConnectionThroughRoute(db, company.id, { config: { url: remote.url }, ...naming("Old") });
        const edits: number[] = [];
        const edit = async (which: keyof typeof keys) => { edits.push((await patchConnection(db, connection.id, naming(which))).status); };
        // The connection is always read with the old key and its grant with the new one: at the start of
        // the check, and in both looks before its request, the one for the address and the one for the header.
        const steps = [{ table: connectionGrants, edit: "New" }, ...[1, 2].flatMap(() => [{ table: toolConnections, edit: "Old" }, { table: connectionGrants, edit: "New" }] as const)] as const;
        let at = 0, opened = false;
        const overtaken = beforeWholeReads(db, async (table) => {
          if (table === toolConnections) opened = true;
          if (opened && steps[at]?.table === table) await edit(steps[at++]!.edit);
        });
        const before = remote.requestCount();
        await toolAccessService(overtaken)[step]({ id: connection.id, companyId: company.id });
        expect(edits).toEqual([200, 200, 200, 200, 200]);
        const sent = remote.requestsSince(before).map((entry) => entry.headers.authorization);
        expect(sent.length).toBeGreaterThan(0);
        expect(sent.filter((value) => value !== `Old ${keys.Old}` && value !== `New ${keys.New}`)).toHaveLength(0);
      } finally {
        await remote.close();
      }
    });

    it.each(["checkHealth", "refreshCatalog"] as const)("(%s) another company's connection isn't found, and its server receives nothing", async (step) => {
      const [company, other] = [await createCompany(db), await createCompany(db)];
      const remote = await startRecordingMcpServer();
      try {
        const secret = await createSecretThroughRoute(db, company.id, synthetic());
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url }, credentialRefs: [headerRef(secret.id)], credentialSecretRefs: [secretRef(secret.id)],
        });
        const before = { row: await connectionRow(db, connection.id), requests: remote.requestCount() };
        await expect(toolAccessService(db)[step]({ id: connection.id, companyId: other.id })).rejects.toMatchObject({ status: 404 });
        expect({ row: await connectionRow(db, connection.id), requests: remote.requestCount() }).toEqual(before);
      } finally {
        await remote.close();
      }
    });
  });

  // Taking a connection's key off empties its organization grant too: the next
  // call carries no key. The key was saved for the connection's address, so
  // the connection stays there. For another address the app is added again. The
  // same key, or another one, can be put on again at the same address.
  describe("42: a key taken off a connection, and then a move", () => {
    it.each(policies)("(%s) an edit and setting it up again both answer 409 for another address, also once the key is deleted, and the next call goes to the connection's own address without a key", async (policy) => {
      const company = await createCompany(db);
      await db.insert(companyMemberships).values({
        companyId: company.id, principalType: "user", principalId: BOARD_USER, status: "active", membershipRole: "admin",
      });
      const key = synthetic();
      const oldServer = await startRecordingMcpServer(), newServer = await startRecordingMcpServer();
      try {
        const name = `Staying connection ${randomUUID()}`;
        const connection = await createConnectionThroughRoute(db, company.id, { name, config: { url: oldServer.url }, credentialPolicy: policy });
        await reconnect(db, connection.id, { [HEADER_PATH]: key });
        const { credentialRefs, credentialSecretRefs } = await connectionRow(db, connection.id);
        const secretId = credentialRefs[0]!.secretId;
        const takeOff = async () => expect((await patchConnection(db, connection.id, { credentialRefs: [], credentialSecretRefs: [] })).status).toBe(200);
        const moves = async () => [
          await patchConnection(db, connection.id, { config: { url: newServer.url } }),
          await request(toolAccessApp(db)).post(`/api/companies/${company.id}/tools/apps/connect`)
            .send({ reconnectConnectionId: connection.id, link: newServer.url, name, credentialValues: { [HEADER_PATH]: synthetic() } }),
        ].map(({ status, body }) => ({ status, code: body?.details?.code ?? body?.code }));
        const refused = { status: 409, code: "credential_destination_changed" };
        const callWithoutKey = async () => {
          const before = oldServer.toolCalls().length;
          expect((await agentCall(db, company.id, connection.id)).status).toBe(200);
          return oldServer.toolCalls().slice(before).map((entry) => entry.headers.authorization ?? null);
        };

        await takeOff();
        expect((await credentialState(db, connection.id, [secretId])).grant).toEqual({ status: "active", credentialSecretRefs: [] });
        expect(await moves()).toEqual([refused, refused]);
        expect(await callWithoutKey()).toEqual([null]);

        const requestable = credentialSecretRefs.map(({ madeByConnection: _mark, ...ref }) => ref);
        expect((await patchConnection(db, connection.id, { credentialRefs, credentialSecretRefs: requestable })).status).toBe(200);
        await expectCallSucceedsWith(db, company.id, connection.id, oldServer, { authorization: key });
        await takeOff();
        // Once for each secret, on one grant that nobody revoked and no call reads.
        const revoked = await db.select().from(connectionGrants).where(and(eq(connectionGrants.connectionId, connection.id), eq(connectionGrants.status, "revoked")));
        expect(revoked.map((grant) => ({
          kind: grant.kind, isDefault: grant.isDefault, revoked: grant.revokedAt !== null, by: grant.revokedByUserId ?? grant.revokedByAgentId,
          secretIds: grant.credentialSecretRefs.map((ref) => ref.secretId),
        }))).toEqual([{ kind: "organization", isDefault: false, revoked: true, by: null, secretIds: [secretId] }]);

        const deleted = await request(secretsApp(db)).delete(`/api/secrets/${secretId}`);
        expect(deleted.status, JSON.stringify(deleted.body?.error ?? null)).toBe(200);
        expect(await moves()).toEqual([refused, refused]);
        expect(await callWithoutKey()).toEqual([null]);
        expect((await connectionRow(db, connection.id)).config.url).toBe(oldServer.url);
        expect(newServer.requestsSince(0).filter((entry) => String(entry.headers.authorization).includes(key))).toEqual([]);
      } finally {
        await oldServer.close();
        await newServer.close();
      }
    });
  });

  // A plugin gets the key together with the connection's settings, and takes
  // its host from them. An edit can change both at once, so a call that read
  // the settings before the edit and the key after it is refused before the
  // plugin's worker is asked. The worker is a real process that writes down the
  // settings and the key of each call it gets.
  describe("43: a plugin's settings and key that change inside one agent call", () => {
    it.each(policies)("(%s) the call is refused before the plugin gets the new key with the earlier settings, and the next call carries the new key with the new settings", async (policy) => {
      const company = await createCompany(db);
      await db.insert(companyMemberships).values({
        companyId: company.id, principalType: "user", principalId: BOARD_USER, status: "active", membershipRole: "admin",
      });
      const pluginKey = `synthetic.inspection${randomUUID().slice(0, 8)}`;
      const manifestJson = pluginManifestV1Schema.parse({
        id: pluginKey, apiVersion: 1, version: "1.0.0", displayName: "Inspection", description: "Inspection connector", author: "Tests",
        categories: ["connector"], capabilities: ["connectors.provide"], entrypoints: { worker: "worker.js" },
        apps: [{
          schemaVersion: 1, slug: "inspection", name: "Inspection", description: "Inspect stacks", categories: ["developer"],
          branding: { logoUrl: "/brands/apps/api-key-generic.svg" }, urlPatterns: [],
          methods: [{
            key: "api-key", label: "API key", transport: "plugin", auth: "api_key", ownershipModes: ["customer"],
            whenToUse: "Use an API key.", guidanceMd: "Paste a key.", riskTier: "S2",
            credentialFields: [{ key: "apiKey", label: "API key", type: "password", required: true, placeholder: "key", secret: true }],
            settingsSchema: { type: "object", properties: { region: { type: "string", enum: ["us", "eu"] } }, required: ["region"], additionalProperties: false },
            tools: { kind: "static", list: [{ name: "list_stacks", displayName: "List stacks", description: "List stacks.", risk: "read", parametersSchema: { type: "object" } }] },
          }],
        }],
      }) as PaperclipPluginManifestV1;
      const [plugin] = await db.insert(plugins).values({ pluginKey, packageName: `@synthetic/${pluginKey}`, version: "1.0.0", manifestJson, status: "ready" }).returning();
      const directory = mkdtempSync(path.join(tmpdir(), "paperclip-plugin-settings-"));
      const received = path.join(directory, "calls.jsonl");
      const entrypointPath = path.join(directory, "worker.cjs");
      writeFileSync(entrypointPath, `require("node:readline").createInterface({ input: process.stdin }).on("line", (line) => {
        const { id, method, params } = JSON.parse(line);
        if (id === undefined) return;
        if (method === "executeTool") {
          const { settings, credential } = params.runContext.connection;
          require("node:fs").appendFileSync(${JSON.stringify(received)}, JSON.stringify([settings.region, credential.value]) + "\\n");
        }
        const result = method === "initialize" ? { ok: true, supportedMethods: ["executeTool"] } : method === "executeTool" ? { content: "done" } : {};
        process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id, result }) + "\\n");
        if (method === "shutdown") setImmediate(() => process.exit(0));
      });`);
      const workers = createPluginWorkerManager();
      const oldKey = synthetic(), newKey = synthetic();
      try {
        await workers.startWorker(plugin!.id, {
          entrypointPath, manifest: manifestJson, config: {}, instanceInfo: { instanceId: "synthetic", hostVersion: "1.0.0" }, apiVersion: 1, hostHandlers: {},
        });
        setPluginConnectorWorkers(workers);
        const app = toolAccessApp(db);
        const connected = await request(app).post(`/api/companies/${company.id}/tools/apps/connect`).send({
          galleryKey: pluginAppSlug(pluginKey, "inspection"), connectionMethodKey: "api-key", name: `Inspection ${randomUUID()}`, grantKind: "organization",
          settings: { region: "eu" }, credentialValues: { "credentials.apiKey": oldKey },
        });
        expect(connected.status, JSON.stringify(connected.body?.error ?? null)).toBe(201);
        const connectionId = connected.body.connectionId as string;
        const finished = await request(app).post(`/api/companies/${company.id}/tools/apps/${connectionId}/finish`).send({
          enabledCatalogEntryIds: connected.body.catalog.map((entry: { id: string }) => entry.id), askFirstCatalogEntryIds: [], access: "all_agents",
        });
        expect(finished.status, JSON.stringify(finished.body?.error ?? null)).toBe(200);
        if (policy !== "shared") expect((await patchConnection(db, connectionId, { credentialPolicy: policy })).status).toBe(200);
        const next = await createSecretThroughRoute(db, company.id, newKey);
        const gap: Gap = { reader: "agent call", copied: false, between: null };
        const call = await prepareAgentCall(db, company.id, connectionId, readingAcross(db, gap));
        const { config } = await connectionRow(db, connectionId);
        let edited: number | null = null;
        gap.copied = false;
        gap.between = async () => {
          edited = (await patchConnection(db, connectionId, {
            config: { ...config, settings: { region: "us" } }, credentialSecretRefs: [secretRef(next.id, "credentials.apiKey")],
          })).status;
        };
        const refused = await call({});
        const again = await call({ again: true });
        const calls = existsSync(received) ? readFileSync(received, "utf8").trim().split("\n")
          .map((line) => { const [region, key] = JSON.parse(line); return `${region} with the ${key === oldKey ? "earlier" : key === newKey ? "new" : "?"} key`; }) : [];
        expect({
          edited, grantSecretIds: (await defaultOrganizationGrant(db, connectionId)).credentialSecretRefs.map((ref) => ref.secretId),
          call: { status: refused.status, code: refused.body?.reasonCode ?? null }, next: again.status, calls,
        }).toEqual({ edited: 200, grantSecretIds: [next.id], call: { status: 422, code: "credential_destination_changed" }, next: 200, calls: ["us with the new key"] });
      } finally {
        setPluginConnectorWorkers(null);
        await workers.stopAll();
        await db.delete(plugins).where(eq(plugins.id, plugin!.id));
        rmSync(directory, { recursive: true, force: true });
      }
    });
  });

  // Refreshing a sign-in's token is a request of its own, to the sign-in
  // service the connection names. The connection can be removed and signed in
  // at another server between the refresh's read of the connection and its read
  // of the grant. The refresh keeps to its own grant, which Remove ended, so the
  // new sign-in's refresh token stays with its own service.
  describe("44: a token refresh whose connection is signed in elsewhere meanwhile", () => {
    it.each(["health-check", "catalog/refresh"] as const)("(%s) the earlier sign-in service never receives the later sign-in's refresh token", async (route) => {
      const company = await createCompany(db);
      await db.insert(companyMemberships).values({
        companyId: company.id, principalType: "user", principalId: BOARD_USER, status: "active", membershipRole: "admin",
      });
      const app = toolAccessApp(db);
      const name = `Signed in ${randomUUID()}`;
      const signIn = async (server: { origin: string }, reconnectConnectionId?: string) => {
        const connected = await request(app).post(`/api/companies/${company.id}/tools/apps/connect`)
          .send({ link: `${server.origin}/mcp`, name, grantKind: "organization", ...(reconnectConnectionId ? { reconnectConnectionId } : {}) });
        expect(connected.status, JSON.stringify(connected.body?.error ?? null)).toBe(201);
        const state = new URL(connected.body.auth.startUrl).searchParams.get("state");
        const completed = await request(app).get("/api/tools/oauth/callback").query({ state, code: "synthetic-code", iss: server.origin });
        expect(completed.status, JSON.stringify(completed.body?.error ?? null)).toBe(200);
        const finished = await request(app).post(`/api/companies/${company.id}/tools/apps/${connected.body.connectionId}/finish`)
          .send({ enabledCatalogEntryIds: completed.body.catalog.map((entry: { id: string }) => entry.id), askFirstCatalogEntryIds: [], access: "all_agents" });
        expect(finished.status, JSON.stringify(finished.body?.error ?? null)).toBe(200);
        return connected.body.connectionId as string;
      };
      const gap: Gap = { reader: "check", copied: false, between: null };
      let connectionId = "";
      let moved = false;
      const later = await startOAuthMcpServer();
      // The refused listing makes the check refresh the token: the refresh reads the connection, and then the move commits.
      const earlier = await startOAuthMcpServer({ onMcp: async () => {
        if (moved || !connectionId || gap.between) return;
        gap.copied = false;
        gap.between = async () => {
          moved = true;
          expect((await removeThroughRoute(connectionId)).removal).toBeTruthy();
          await signIn(later, connectionId);
        };
      } });
      try {
        connectionId = await signIn(earlier);
        gap.between = null;
        earlier.refuseIssuedTokens();
        await request(toolAccessApp(readingAcross(db, gap))).post(`/api/tool-connections/${connectionId}/${route}`).send({});
        expect(moved).toBe(true);
        expect((await connectionRow(db, connectionId)).config.url).toBe(`${later.origin}/mcp`);
        expect(earlier.receivedRefreshTokens().filter((token) => token === later.refreshToken)).toHaveLength(0);
      } finally {
        await earlier.close();
        await later.close();
      }
    });
  });

  // Listing the accounts behind a gateway of apps is not one of the two checks:
  // it reads the connection and its key in requests of its own. Wherever an
  // edit that gives the connection another address and its first key lands
  // among those reads, the earlier server never receives that key.
  describe("45: a gateway of apps that moves while its accounts are listed", () => {
    it.each(policies)("(%s) the earlier server never receives the first key, wherever the edit lands", async (policy) => {
      const company = await createCompany(db);
      await db.insert(companyMemberships).values({
        companyId: company.id, principalType: "user", principalId: BOARD_USER, status: "active", membershipRole: "admin",
      });
      const oldServer = await startRecordingMcpServer(undefined, "execute"), newServer = await startRecordingMcpServer(undefined, "execute");
      try {
        const newKeys: string[] = [], edits: number[] = [];
        for (let reads = 0, more = true; more && reads < 60; reads += 1) {
          const newKey = synthetic();
          newKeys.push(newKey);
          const secret = await createSecretThroughRoute(db, company.id, newKey);
          const config = { sourceTemplateKey: "executor", connectionMethodKey: "mcp" };
          const connection = await createConnectionThroughRoute(db, company.id, {
            authKind: "oauth", config: { ...config, url: oldServer.url }, credentialPolicy: policy,
          });
          expect((await refreshCatalog(db, connection.id)).status).toBe(200);
          const catalog = await request(toolAccessApp(db)).get(`/api/tool-connections/${connection.id}/catalog`);
          const finished = await request(toolAccessApp(db)).post(`/api/companies/${company.id}/tools/apps/${connection.id}/finish`).send({
            enabledCatalogEntryIds: ((catalog.body.catalog ?? catalog.body) as Array<{ id: string }>).map((entry) => entry.id), askFirstCatalogEntryIds: [], access: "all_agents",
          });
          expect(finished.status, JSON.stringify(finished.body?.error ?? null)).toBe(200);
          const gap: Gap = { reader: "check", copied: false, reads, between: async () => {
            edits.push((await patchConnection(db, connection.id, { ...moveWithFirstKey(newServer.url, secret.id, "token"), config: { ...config, url: newServer.url } })).status);
          } };
          await request(toolAccessApp(readingAcross(db, gap))).post(`/api/tool-connections/${connection.id}/aggregator/apps/sync`).send({ force: true });
          // The listing goes on after the answer; its row says when it is over.
          const syncing = () => db.select({ id: toolConnectionAppSyncs.id }).from(toolConnectionAppSyncs)
            .where(and(eq(toolConnectionAppSyncs.connectionId, connection.id), eq(toolConnectionAppSyncs.status, "syncing")));
          for (const deadline = Date.now() + 30_000; (await syncing()).length > 0;) expect(Date.now()).toBeLessThan(deadline);
          more = gap.between === null;
        }
        expect(edits.length).toBeGreaterThan(2);
        expect(edits.every((status) => status === 200)).toBe(true);
        expect(oldServer.requestCount()).toBeGreaterThan(0);
        expect(oldServer.requestsSince(0).filter((entry) => newKeys.some((key) => String(entry.headers.authorization).includes(key)))).toHaveLength(0);
      } finally {
        await oldServer.close();
        await newServer.close();
      }
    });
  });

  // What a write takes off a connection stays known to it until the connection
  // is removed. Each case drives real edits and reconnects, then Remove, and
  // looks at what the vault still holds of the keys connection setup wrote.
  type KeyPolicy = (typeof policies)[number] | "per_agent";
  const keyPolicies = [...policies, "per_agent"] as const satisfies readonly KeyPolicy[];

  async function companyWithManager() {
    const company = await createCompany(db);
    await db.insert(companyMemberships).values({
      companyId: company.id, principalType: "user", principalId: BOARD_USER, status: "active", membershipRole: "admin",
    });
    return company;
  }

  // The secret a connection's calls use for its header: from its active
  // organization grant, or from its agent's grant.
  async function keyInUse(connectionId: string, policy: KeyPolicy) {
    const [grant] = await db.select().from(connectionGrants).where(and(
      eq(connectionGrants.connectionId, connectionId), eq(connectionGrants.status, "active"),
      eq(connectionGrants.kind, policy === "per_agent" ? "agent" : "organization"),
    ));
    return grant?.credentialSecretRefs.find((ref) => ref.configPath === HEADER_PATH)?.secretId ?? null;
  }

  // A connection whose header key its own setup or reconnect wrote. An older
  // release left the same refs without the mark.
  async function connectionWithOwnKey(companyId: string, url: string, policy: KeyPolicy, left: "by this release" | "by an older release" = "by this release") {
    const key = synthetic();
    const { id: connectionId } = await createConnectionThroughRoute(db, companyId, { config: { url }, credentialPolicy: policy });
    if (policy === "per_agent") {
      const [agent] = await db.insert(agents).values({
        companyId, name: `Agent ${randomUUID()}`, role: "engineer", adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {},
      }).returning();
      await db.insert(connectionGrants).values({ companyId, connectionId, kind: "agent", subjectAgentId: agent!.id, status: "active", isDefault: false });
    }
    await reconnect(db, connectionId, { [HEADER_PATH]: key });
    const secretId = (await keyInUse(connectionId, policy))!;
    expect((await secretRow(db, secretId)).key.startsWith("tool_app.")).toBe(true);
    if (left === "by an older release") await asAnOlderSignInLeftIt(connectionId);
    return { id: connectionId, secretId, key };
  }

  // The company's secrets that connection setup wrote and the vault still holds.
  async function ownKeysLeft(companyId: string) {
    return (await db.select({ id: companySecrets.id, key: companySecrets.key }).from(companySecrets).where(eq(companySecrets.companyId, companyId)))
      .filter((row) => row.key.startsWith("tool_app.")).map((row) => row.id).sort();
  }

  const KEY_OFF = { credentialRefs: [], credentialSecretRefs: [] };
  const namingInBothLists = (secretId: string) => ({ credentialRefs: [headerRef(secretId)], credentialSecretRefs: [secretRef(secretId)] });

  describe("46: Remove after a key was replaced or taken off", () => {
    it.each(keyPolicies)("(%s) a key an older release saved, replaced by a reconnect: both keys are gone", async (policy) => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const connection = await connectionWithOwnKey(company.id, remote.url, policy, "by an older release");
        await reconnect(db, connection.id, { [HEADER_PATH]: synthetic() });
        const next = await keyInUse(connection.id, policy);
        expect(await ownKeysLeft(company.id)).toEqual([connection.secretId, next].sort());
        await removeThroughRoute(connection.id);
        expect(await ownKeysLeft(company.id)).toEqual([]);
      } finally {
        await remote.close();
      }
    });

    // An older release's reconnect wrote the connection and not its grant.
    it.each(policies.flatMap((policy) => (["a reconnect", "an edit", "taking it off"] as const).map((change) => [policy, change] as const)))("(%s) a key that only the connection holds, then %s: every key is gone", async (policy, change) => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const connection = await connectionWithOwnKey(company.id, remote.url, policy, "by an older release");
        await db.update(connectionGrants).set({ credentialSecretRefs: [] }).where(eq(connectionGrants.connectionId, connection.id));
        const handMadeValue = synthetic();
        const handMade = await createSecretThroughRoute(db, company.id, handMadeValue);
        if (change === "a reconnect") await reconnect(db, connection.id, { [HEADER_PATH]: synthetic() });
        else expect((await patchConnection(db, connection.id, change === "an edit" ? namingInBothLists(handMade.id) : KEY_OFF)).status).toBe(200);
        expect(await keyInUse(connection.id, policy)).not.toBe(connection.secretId);
        await removeThroughRoute(connection.id);
        expect(await ownKeysLeft(company.id)).toEqual([]);
        await expectSecretKept(company.id, handMade.id, handMadeValue);
      } finally {
        await remote.close();
      }
    });

    it.each(keyPolicies)("(%s) three reconnects at once: each answers 200, and no key of the connection stays", async (policy) => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const connection = await connectionWithOwnKey(company.id, remote.url, policy, "by an older release");
        const answers = await inLockOrder(connection.id, [1, 2, 3].map(() => () => reconnectRequest(db, connection.id, { [HEADER_PATH]: synthetic() })));
        expect(answers.map((answer) => answer.status)).toEqual([200, 200, 200]);
        expect((await ownKeysLeft(company.id)).length).toBeGreaterThan(1);
        await removeThroughRoute(connection.id);
        expect(await ownKeysLeft(company.id)).toEqual([]);
      } finally {
        await remote.close();
      }
    });

    it.each(policies)("(%s) a key the connection made, replaced by an edit: it is gone, and the hand-made one is kept", async (policy) => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const connection = await connectionWithOwnKey(company.id, remote.url, policy);
        const handMadeValue = synthetic();
        const handMade = await createSecretThroughRoute(db, company.id, handMadeValue);
        expect((await patchConnection(db, connection.id, namingInBothLists(handMade.id))).status).toBe(200);
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: handMadeValue });
        await removeThroughRoute(connection.id);
        expect(await ownKeysLeft(company.id)).toEqual([]);
        await expectSecretKept(company.id, handMade.id, handMadeValue);
      } finally {
        await remote.close();
      }
    });

    it.each(policies)("(%s) a key taken off, another put on and taken off again: both are gone", async (policy) => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const connection = await connectionWithOwnKey(company.id, remote.url, policy);
        expect((await patchConnection(db, connection.id, KEY_OFF)).status).toBe(200);
        await reconnect(db, connection.id, { [HEADER_PATH]: synthetic() });
        expect(await ownKeysLeft(company.id)).toHaveLength(2);
        expect((await patchConnection(db, connection.id, KEY_OFF)).status).toBe(200);
        await removeThroughRoute(connection.id);
        expect(await ownKeysLeft(company.id)).toEqual([]);
      } finally {
        await remote.close();
      }
    });

    // Cognee's keys are no headers, so an agent's own ones stand on its grant alone.
    it.each([1, 3])("(per_agent) keys that only the agent's grant holds, replaced by reconnects, %s at once: all are gone", async (count) => {
      const company = await companyWithManager();
      await instanceSettingsService(db).updateExperimental({ enableMemoryConnectors: true });
      const tenant = await startAnsweringServer(200, "[]");
      const app = boardApp(toolAccessRoutes(db, {
        remoteHttpEndpointLookup: async () => [{ address: "203.0.113.7", family: 4 }],
        remoteHttpRequest: (url, init) => fetch(new URL(new URL(url).pathname, tenant.url), init),
      }));
      const credentialValues = () => ({ "env.COGNEE_BASE_URL": `https://t${randomUUID().slice(0, 8)}.aws.cognee.ai`, "env.COGNEE_API_KEY": synthetic() });
      try {
        const [agent] = await db.insert(agents).values({
          companyId: company.id, name: `Agent ${randomUUID()}`, role: "engineer", adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {},
        }).returning();
        const connected = await request(app).post(`/api/companies/${company.id}/tools/apps/connect`)
          .send({ galleryKey: "cognee", name: `Cognee ${randomUUID()}`, grantKind: "agent", subjectAgentId: agent!.id, credentialValues: credentialValues() });
        expect(connected.status, JSON.stringify(connected.body?.error ?? null)).toBe(201);
        const connectionId = connected.body.connectionId as string;
        await asAnOlderSignInLeftIt(connectionId);
        const answers = await inLockOrder(connectionId, Array.from({ length: count }, () => () =>
          request(app).post(`/api/tool-connections/${connectionId}/reconnect`).send({ credentialValues: credentialValues() })));
        expect(answers.map((answer) => answer.status)).toEqual(answers.map(() => 200));
        expect((await ownKeysLeft(company.id)).length).toBeGreaterThan(2);
        await removeThroughRoute(connectionId);
        expect(await ownKeysLeft(company.id)).toEqual([]);
      } finally {
        await instanceSettingsService(db).updateExperimental({ enableMemoryConnectors: false });
        await tenant.close();
      }
    });

    // No organization grant follows an edit of such a connection: the header
    // key stands on the connection alone.
    it.each(["per_user", "per_agent"] as const)("(%s) a key on the connection's own header, replaced by an edit: it is gone", async (policy) => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const [first, second] = [await createSecretThroughRoute(db, company.id, synthetic()), await createSecretThroughRoute(db, company.id, synthetic())];
        const connection = await createConnectionThroughRoute(db, company.id, { config: { url: remote.url }, credentialPolicy: policy, credentialRefs: [headerRef(first.id)] });
        await giveConnectionStyleKey(db, first.id, "credentials_authorization");
        expect((await patchConnection(db, connection.id, { credentialRefs: [headerRef(second.id)] })).status).toBe(200);
        await removeThroughRoute(connection.id);
        expect(await ownKeysLeft(company.id)).toEqual([]);
        expect((await secretRow(db, second.id)).status).toBe("active");
      } finally {
        await remote.close();
      }
    });
  });

  describe("47: Remove after a key that something else uses was replaced", () => {
    it.each(keyPolicies)("(%s) a key another connection uses too stays with its value, and goes with that connection", async (policy) => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const connection = await connectionWithOwnKey(company.id, remote.url, policy);
        const other = await createConnectionThroughRoute(db, company.id, { config: { url: remote.url }, ...namingInBothLists(connection.secretId) });
        await reconnect(db, connection.id, { [HEADER_PATH]: synthetic() });
        await removeThroughRoute(connection.id);
        expect(await ownKeysLeft(company.id)).toEqual([connection.secretId]);
        await expectSecretKept(company.id, connection.secretId, connection.key);
        await expectRefreshSendsWith(db, other.id, remote, { authorization: connection.key });
        await expectCallSucceedsWith(db, company.id, other.id, remote, { authorization: connection.key });
        await removeThroughRoute(other.id);
        expect(await ownKeysLeft(company.id)).toEqual([]);
      } finally {
        await remote.close();
      }
    });

    it.each([...keyPolicies.map((policy) => [policy, "a reconnect"] as const), ...policies.map((policy) => [policy, "an edit"] as const)])("(%s) a key an environment uses too, replaced by %s, stays with its value, and the environment still reads it", async (policy, change) => {
      const company = await companyWithManager();
      const port = await closedPort();
      const remote = await startRecordingMcpServer();
      try {
        const connection = await connectionWithOwnKey(company.id, remote.url, policy);
        const environment = await bindToEnvironment(company.id, port, connection.secretId);
        expect(environment.status, JSON.stringify(environment.body?.error ?? null)).toBe(201);
        const probe = () => request(environmentsApp()).post(`/api/environments/${environment.body.id}/probe`).query({ companyId: company.id }).send({});
        const before = await probe();
        expect(before.status, JSON.stringify(before.body?.error ?? null)).toBe(200);
        if (change === "a reconnect") await reconnect(db, connection.id, { [HEADER_PATH]: synthetic() });
        else expect((await patchConnection(db, connection.id, namingInBothLists((await createSecretThroughRoute(db, company.id, synthetic())).id))).status).toBe(200);
        await removeThroughRoute(connection.id);
        expect(await ownKeysLeft(company.id)).toEqual([connection.secretId]);
        await expectSecretKept(company.id, connection.secretId, connection.key);
        const after = await probe();
        expect(after.status, JSON.stringify(after.body?.error ?? null)).toBe(200);
        expect(after.body).toMatchObject({ ok: before.body.ok, driver: "ssh" });
      } finally {
        await remote.close();
      }
    });

    it.each(policies)("(%s) a hand-made key with a key of its own, replaced by a reconnect, stays with its value", async (policy) => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const value = synthetic();
        const handMade = await createSecretThroughRoute(db, company.id, value);
        const connection = await createConnectionThroughRoute(db, company.id, { config: { url: remote.url }, credentialPolicy: policy, ...namingInBothLists(handMade.id) });
        await reconnect(db, connection.id, { [HEADER_PATH]: synthetic() });
        await removeThroughRoute(connection.id);
        await expectSecretKept(company.id, handMade.id, value);
        expect(await ownKeysLeft(company.id)).toEqual([]);
      } finally {
        await remote.close();
      }
    });
  });

  // An agent asks for a token of its own through a connection's token broker.
  // The request reads the connection, and later brings the connection's
  // organization grant into line with it. An edit can commit between the two:
  // the grant takes what the edit left, not what the request read.
  describe("48: an edit that commits during a token request", () => {
    it.each((["key replaced", "key taken off", "broker off, key replaced"] as const).flatMap((change) => policies.map((policy) => [change, policy] as const)))("(%s, %s) the grant keeps what the edit left, and the next agent call uses it", async (change, policy) => {
      const allowedHosts = process.env.PAPERCLIP_TOKEN_BROKER_ALLOWED_HOSTS;
      process.env.PAPERCLIP_TOKEN_BROKER_ALLOWED_HOSTS = "127.0.0.1";
      const company = await companyWithManager();
      const oldKey = synthetic(), newKey = synthetic();
      const label = (value: unknown) => String(value ?? null).replaceAll(oldKey, "old").replaceAll(newKey, "new");
      const exchanged: string[] = [];
      const remote = await startRecordingMcpServer();
      const broker = await startAnsweringServer(200, JSON.stringify({ token: "synthetic-issued", access_token: "synthetic-issued", expires_in: 300 }),
        (headers) => { exchanged.push(label(headers.authorization)); });
      try {
        const [first, second] = [await createSecretThroughRoute(db, company.id, oldKey), await createSecretThroughRoute(db, company.id, newKey)];
        const connection = await createConnectionThroughRoute(db, company.id, {
          credentialPolicy: policy, ...namingInBothLists(first.id),
          config: { url: remote.url, tokenBroker: {
            enabled: change !== "broker off, key replaced", path: "exchange", protocol: "generic", tokenUrl: `${broker.url}exchange`,
            parentCredentialConfigPath: HEADER_PATH, parentScopes: ["read"],
          } },
        });
        expect((await refreshCatalog(db, connection.id)).status).toBe(200);
        const [agent] = await db.insert(agents).values({
          companyId: company.id, name: `Agent ${randomUUID()}`, role: "engineer", adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {},
        }).returning();
        const call = await prepareAgentCall(db, company.id, connection.id, db, { agent: agent!, responsibleUserId: BOARD_USER });
        const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agent!.id));
        await db.insert(toolConnectionInstalls).values({ companyId: company.id, connectionId: connection.id, targetType: "agent", targetId: agent!.id });
        const [profile] = await db.insert(toolProfiles).values({
          companyId: company.id, profileKey: `broker-${randomUUID()}`, name: `Broker ${randomUUID()}`, defaultAction: "deny",
        }).returning();
        await db.insert(toolProfileBindings).values({ companyId: company.id, profileId: profile!.id, targetType: "agent", targetId: agent!.id });
        await db.insert(toolProfileEntries).values([
          { companyId: company.id, profileId: profile!.id, selectorType: "connection", effect: "include", connectionId: connection.id },
          { companyId: company.id, profileId: profile!.id, selectorType: "tool_name", effect: "include", toolName: "connection_token.mint" },
        ]);

        const edits: number[] = [];
        const app = express();
        app.use(express.json());
        app.use((req, _res, next) => {
          req.actor = { type: "agent", agentId: agent!.id, companyId: company.id, runId: run!.id, source: "agent_jwt" };
          next();
        });
        app.use("/api", toolAccessRoutes(readingAcross(db, { reader: "edit", copied: false, between: async () => {
          edits.push((await patchConnection(db, connection.id, change === "key taken off" ? KEY_OFF : namingInBothLists(second.id))).status);
        } })));
        app.use(errorHandler);
        const answer = await request(app).post(`/api/agents/me/connections/${connection.id}/token`).send({});

        const onGrant = (await defaultOrganizationGrant(db, connection.id)).credentialSecretRefs.map((ref) => ref.secretId);
        const before = remote.toolCalls().length;
        const next = await call();
        expect({
          edits, answer: answer.status, exchanged, onGrant: onGrant.map((id) => id === second.id ? "new" : id === first.id ? "old" : id),
          next: next.status, carried: remote.toolCalls().slice(before).map((entry) => label(entry.headers.authorization)),
        }).toEqual({
          "key replaced": { edits: [200], answer: 200, exchanged: ["Bearer new"], onGrant: ["new"], next: 200, carried: ["Bearer new"] },
          "key taken off": { edits: [200], answer: 422, exchanged: [], onGrant: [], next: 200, carried: ["null"] },
          "broker off, key replaced": { edits: [200], answer: 403, exchanged: [], onGrant: ["new"], next: 200, carried: ["Bearer new"] },
        }[change]);
      } finally {
        await remote.close();
        await broker.close();
        if (allowedHosts === undefined) delete process.env.PAPERCLIP_TOKEN_BROKER_ALLOWED_HOSTS;
        else process.env.PAPERCLIP_TOKEN_BROKER_ALLOWED_HOSTS = allowedHosts;
      }
    });
  });

  // Every write of a connection's keys locks its grants, and then the
  // connection. A grant can be added between the two, and another write can
  // hold it by then and wait for the grants this one holds. So a write does not
  // wait for such a grant: it stores nothing and asks for another try. The
  // case holds the connection back while the grant is added and the other write
  // takes its locks, in the order every write takes them.
  describe("49: a grant added while a write waits for the connection", () => {
    it.each(["a reconnect", "an edit"] as const)("(%s) answers 409 and stores nothing while another write holds that grant, and the other write goes on", async (write) => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const connection = await connectionWithOwnKey(company.id, remote.url, "shared", "by an older release");
        const stored = async () => ({ keys: await ownKeysLeft(company.id), inUse: await keyInUse(connection.id, "shared"), refs: (await connectionRow(db, connection.id)).credentialSecretRefs });
        const before = await stored();
        let writing!: Promise<{ status: number; body: any }>, other!: Promise<number>;
        await db.transaction(async (held) => {
          await held.select({ id: toolConnections.id }).from(toolConnections).where(eq(toolConnections.id, connection.id)).for("key share");
          writing = Promise.resolve(write === "a reconnect"
            ? reconnectRequest(db, connection.id, { [HEADER_PATH]: synthetic() }) : patchConnection(db, connection.id, KEY_OFF));
          await untilLockWaiters(1);
          // Its id comes first, so the other write locks it before the grant the waiting write holds.
          await db.insert(connectionGrants).values({
            id: `00000000-0000-4000-8000-${randomUUID().slice(24)}`, companyId: company.id, connectionId: connection.id, kind: "organization",
            credentialSecretRefs: [], status: "revoked", isDefault: false, revokedAt: new Date(),
          });
          other = db.transaction(async (tx) => (await tx.select({ id: connectionGrants.id }).from(connectionGrants)
            .where(eq(connectionGrants.connectionId, connection.id)).orderBy(connectionGrants.id).for("update")).length);
          await untilLockWaiters(2);
        });
        const answer = await writing;
        expect({ status: answer.status, retryable: answer.body?.details?.retryable, other: await other, stored: await stored() })
          .toEqual({ status: 409, retryable: true, other: 2, stored: before });
      } finally {
        await remote.close();
      }
    });
  });

  // The mark on a ref records that the connection's own setup, reconnect or
  // sign-in wrote its secret. Only the server writes it, together with that
  // secret, and only a reconnect goes by it. Without it, or where it stands on
  // a secret a person made, a reconnect writes a new secret beside the old one.
  describe("50: what the mark on a connection's own secret decides", () => {
    it.each(keyPolicies)("(%s) Remove gives the same result with and without it", async (policy) => {
      const remote = await startRecordingMcpServer();
      try {
        const results: unknown[] = [];
        for (const left of ["by this release", "by an older release"] as const) {
          const company = await companyWithManager();
          const connection = await connectionWithOwnKey(company.id, remote.url, policy);
          if (policy !== "per_agent") {
            const handMade = await createSecretThroughRoute(db, company.id, synthetic());
            expect((await patchConnection(db, connection.id, namingInBothLists(handMade.id))).status).toBe(200);
            await reconnect(db, connection.id, { [HEADER_PATH]: synthetic() });
          }
          if (left === "by an older release") await asAnOlderSignInLeftIt(connection.id);
          const marks = (await allGrants(connection.id)).flatMap((grant) => grant.credentialSecretRefs).filter((ref) => ref.madeByConnection === true).length;
          expect(marks > 0).toBe(left === "by this release");
          const { removal } = await removeThroughRoute(connection.id);
          results.push({ removal, left: await ownKeysLeft(company.id) });
        }
        expect(results[1]).toEqual(results[0]);
        expect(results[0]).toMatchObject({ left: [] });
      } finally {
        await remote.close();
      }
    });

    it.each(["no mark", "a mark on a secret a person made"] as const)("with %s, a reconnect overwrites nothing", async (state) => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        let connectionId: string, secretId: string, value: string;
        if (state === "no mark") {
          const connection = await connectionWithOwnKey(company.id, remote.url, "shared", "by an older release");
          ({ id: connectionId, secretId, key: value } = connection);
        } else {
          value = synthetic();
          secretId = (await createSecretThroughRoute(db, company.id, value)).id;
          connectionId = (await createConnectionThroughRoute(db, company.id, { config: { url: remote.url }, ...namingInBothLists(secretId) })).id;
          const marked = [{ ...secretRef(secretId), madeByConnection: true as const }];
          await db.update(toolConnections).set({ credentialSecretRefs: marked }).where(eq(toolConnections.id, connectionId));
          await db.update(connectionGrants).set({ credentialSecretRefs: marked }).where(eq(connectionGrants.connectionId, connectionId));
        }
        const next = synthetic();
        await reconnect(db, connectionId, { [HEADER_PATH]: next });
        expect(await keyInUse(connectionId, "shared")).not.toBe(secretId);
        await expectSecretKept(company.id, secretId, value);
        await expectCallSucceedsWith(db, company.id, connectionId, remote, { authorization: next });
      } finally {
        await remote.close();
      }
    });

    // Section 13 sends one on the create, edit and installation routes.
    it.each(["connect", "reconnect"] as const)("a mark sent on the %s route is not stored: only the secret the server wrote carries one", async (route) => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const handMade = await createSecretThroughRoute(db, company.id, synthetic());
        const sent = { credentialValues: { [HEADER_PATH]: synthetic() }, credentialRefs: [headerRef(handMade.id)], credentialSecretRefs: [{ ...secretRef(handMade.id), madeByConnection: true }] };
        let connectionId = route === "reconnect"
          ? (await createConnectionThroughRoute(db, company.id, { config: { url: remote.url }, ...namingInBothLists(handMade.id) })).id : "";
        const answer = await request(toolAccessApp(db)).post(route === "reconnect" ? `/api/tool-connections/${connectionId}/reconnect` : `/api/companies/${company.id}/tools/apps/connect`)
          .send({ ...sent, ...(route === "connect" ? { link: remote.url, name: `Marked ${randomUUID()}`, grantKind: "organization" } : {}) });
        expect(answer.status, JSON.stringify(answer.body?.error ?? null)).toBe(route === "connect" ? 201 : 200);
        connectionId ||= answer.body.connectionId as string;
        const refs = [...(await connectionRow(db, connectionId)).credentialSecretRefs, ...(await allGrants(connectionId)).flatMap((grant) => grant.credentialSecretRefs)];
        const marked = [...new Set(refs.filter((ref) => ref.madeByConnection === true).map((ref) => ref.secretId))];
        expect(marked).toEqual(await ownKeysLeft(company.id));
        expect(marked).toHaveLength(1);
      } finally {
        await remote.close();
      }
    });
  });

  // The grant that keeps what was taken off stands beside the one that calls
  // use, once for each connection however often its key is replaced.
  describe("51: the shared grant and the one that keeps earlier keys, side by side", () => {
    const keeping = async (connectionId: string) => (await db.select().from(connectionGrants).where(eq(connectionGrants.connectionId, connectionId)))
      .filter((grant) => grant.providerTenant?.keepsTakenOffRefs === true);

    it.each(policies)("(%s) a key is replaced, then a person revokes the shared grant: the next call is refused and reaches no server", async (policy) => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const connection = await connectionWithOwnKey(company.id, remote.url, policy, "by an older release");
        const next = synthetic();
        await reconnect(db, connection.id, { [HEADER_PATH]: next });
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: next });
        expect(await keeping(connection.id)).toHaveLength(1);
        const call = await prepareAgentCall(db, company.id, connection.id);
        const shared = await defaultOrganizationGrant(db, connection.id);
        expect((await request(toolAccessApp(db)).delete(`/api/tool-connections/${connection.id}/grants/${shared.id}`)).status).toBe(200);
        const before = remote.requestCount();
        const refused = await call();
        expect(refused.status, JSON.stringify(refused.body)).toBeGreaterThanOrEqual(400);
        expect(remote.requestsSince(before)).toEqual([]);
      } finally {
        await remote.close();
      }
    });

    it.each(keyPolicies)("(%s) a key replaced twice, then Remove: one grant kept both earlier keys, and every key is gone", async (policy) => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const connection = await connectionWithOwnKey(company.id, remote.url, policy, "by an older release");
        const earlier = [connection.secretId];
        for (const last of [false, true]) {
          await reconnect(db, connection.id, { [HEADER_PATH]: synthetic() });
          expect((await keeping(connection.id)).map((grant) => grant.credentialSecretRefs.map((ref) => ref.secretId))).toEqual([earlier]);
          if (last) break;
          earlier.push((await keyInUse(connection.id, policy))!);
          await asAnOlderSignInLeftIt(connection.id);
        }
        expect(await ownKeysLeft(company.id)).toHaveLength(3);
        await removeThroughRoute(connection.id);
        expect(await ownKeysLeft(company.id)).toEqual([]);
      } finally {
        await remote.close();
      }
    });
  });

  // A connection's token requests carry one of its keys to the broker. When it
  // holds several, `parentCredentialName` says which. A shared connection keeps
  // a secret ref for each of its headers, whichever list a request named them in.
  describe("52: which of a connection's keys a token request carries", () => {
    const SECOND = "headers.x-extra-key";
    it.each([
      ["headers only", "shared"], ["headers only", "per_user_with_fallback"], ["both lists", "shared"], ["headers only, then an edit of the other key", "shared"],
    ] as const)("(%s, %s) the one that the settings name, and only that one", async (form, policy) => {
      const allowedHosts = process.env.PAPERCLIP_TOKEN_BROKER_ALLOWED_HOSTS;
      process.env.PAPERCLIP_TOKEN_BROKER_ALLOWED_HOSTS = "127.0.0.1";
      const company = await companyWithManager();
      const first = synthetic(), named = synthetic(), later = synthetic();
      const exchanged: string[] = [];
      const remote = await startRecordingMcpServer();
      const broker = await startAnsweringServer(200, JSON.stringify({ token: "synthetic-issued", access_token: "synthetic-issued", expires_in: 300 }), (headers) => {
        exchanged.push(String(headers.authorization ?? null).replaceAll(first, "first").replaceAll(named, "named").replaceAll(later, "later"));
      });
      try {
        const [firstSecret, namedSecret, laterSecret] = [
          await createSecretThroughRoute(db, company.id, first), await createSecretThroughRoute(db, company.id, named), await createSecretThroughRoute(db, company.id, later),
        ];
        const namedHeader = { ...headerRef(namedSecret.id), name: SECOND, key: "x-extra-key", prefix: null };
        const connection = await createConnectionThroughRoute(db, company.id, {
          credentialPolicy: policy, credentialRefs: [headerRef(firstSecret.id), namedHeader],
          ...(form === "both lists" ? { credentialSecretRefs: [secretRef(firstSecret.id), secretRef(namedSecret.id, SECOND)] } : {}),
          config: { url: remote.url, tokenBroker: {
            enabled: true, path: "exchange", protocol: "generic", tokenUrl: `${broker.url}exchange`, parentCredentialName: SECOND, parentScopes: ["read"],
          } },
        });
        if (form.includes("edit")) expect((await patchConnection(db, connection.id, { credentialRefs: [headerRef(laterSecret.id), namedHeader] })).status).toBe(200);
        expect((await tokenRequest(company.id, connection.id)).status).toBe(200);
        expect(exchanged).toEqual(["Bearer named"]);
      } finally {
        await remote.close();
        await broker.close();
        if (allowedHosts === undefined) delete process.env.PAPERCLIP_TOKEN_BROKER_ALLOWED_HOSTS;
        else process.env.PAPERCLIP_TOKEN_BROKER_ALLOWED_HOSTS = allowedHosts;
      }
    });

    // One credential's path has two spellings, `second` and `credentials.second`.
    // The header, the list of secrets and the token settings may each use another.
    const spellings = ["second", "credentials.second"] as const;
    it.each(policies.flatMap((policy) => (["parentCredentialConfigPath", "parentCredentialName"] as const).flatMap((setting) => spellings.flatMap((header) => spellings.flatMap((list) =>
      spellings.map((settings) => [policy, setting, settings, header, list] as const))))))("(%s, %s is %s) finds the key of the header %s that the list keeps at %s", async (policy, setting, settings, header, list) => {
      const allowedHosts = process.env.PAPERCLIP_TOKEN_BROKER_ALLOWED_HOSTS;
      process.env.PAPERCLIP_TOKEN_BROKER_ALLOWED_HOSTS = "127.0.0.1";
      const company = await companyWithManager();
      const named = synthetic();
      const exchanged: string[] = [];
      const remote = await startRecordingMcpServer();
      const broker = await startAnsweringServer(200, JSON.stringify({ token: "synthetic-issued", access_token: "synthetic-issued", expires_in: 300 }), (headers) => {
        exchanged.push(String(headers.authorization ?? null).replaceAll(named, "named"));
      });
      try {
        const first = await createSecretThroughRoute(db, company.id, synthetic()), second = await createSecretThroughRoute(db, company.id, named);
        const connection = await createConnectionThroughRoute(db, company.id, {
          credentialPolicy: policy, credentialRefs: [headerRef(first.id), headerRef(second.id, header, "x-second-key", null)],
          credentialSecretRefs: [secretRef(first.id), secretRef(second.id, list)],
          config: { url: remote.url, tokenBroker: { enabled: true, path: "exchange", protocol: "generic", tokenUrl: `${broker.url}exchange`, [setting]: settings, parentScopes: ["read"] } },
        });
        const answer = await tokenRequest(company.id, connection.id);
        expect({ status: answer.status, exchanged }).toEqual({ status: 200, exchanged: ["Bearer named"] });
      } finally {
        await remote.close();
        await broker.close();
        if (allowedHosts === undefined) delete process.env.PAPERCLIP_TOKEN_BROKER_ALLOWED_HOSTS;
        else process.env.PAPERCLIP_TOKEN_BROKER_ALLOWED_HOSTS = allowedHosts;
      }
    });

    // The connection's own private keys are for its own sign-in and its
    // container only. Settings that name no credential of it take another one.
    it.each(["oauth.client_private_key", "oauth.client_private_key_next", "railway.ssh_private_key"].flatMap((place) => [[place, "nothing"], [place, "a header it doesn't have"]] as const))("a key at %s never goes to the exchange when the settings name %s", async (place, settings) => {
      const allowedHosts = process.env.PAPERCLIP_TOKEN_BROKER_ALLOWED_HOSTS;
      process.env.PAPERCLIP_TOKEN_BROKER_ALLOWED_HOSTS = "127.0.0.1";
      const company = await companyWithManager();
      const ownKey = synthetic(), header = synthetic();
      const exchanged: string[] = [];
      const remote = await startRecordingMcpServer();
      const broker = await startAnsweringServer(200, JSON.stringify({ token: "synthetic-issued", access_token: "synthetic-issued", expires_in: 300 }), (headers) => {
        exchanged.push(String(headers.authorization ?? null).replaceAll(ownKey, "its own private key").replaceAll(header, "the header's key"));
      });
      try {
        const first = await createSecretThroughRoute(db, company.id, ownKey), second = await createSecretThroughRoute(db, company.id, header);
        const connection = await createConnectionThroughRoute(db, company.id, {
          credentialRefs: [headerRef(second.id)], credentialSecretRefs: [secretRef(first.id, place), secretRef(second.id)],
          config: { url: remote.url, tokenBroker: {
            enabled: true, path: "exchange", protocol: "generic", tokenUrl: `${broker.url}exchange`, parentScopes: ["read"], ...(settings === "nothing" ? {} : { parentCredentialName: "elsewhere" }),
          } },
        });
        const answer = await tokenRequest(company.id, connection.id);
        expect({ status: answer.status, exchanged }).toEqual({ status: 200, exchanged: ["Bearer the header's key"] });
      } finally {
        await remote.close();
        await broker.close();
        if (allowedHosts === undefined) delete process.env.PAPERCLIP_TOKEN_BROKER_ALLOWED_HOSTS;
        else process.env.PAPERCLIP_TOKEN_BROKER_ALLOWED_HOSTS = allowedHosts;
      }
    });

    // Under per_user a key can stand in the headers alone. The grant has it once
    // the connection is shared again, and a token request, refused or not,
    // brings that grant into line with the connection.
    it.each(["the headers alone", "both lists, in two spellings"] as const)("a refused token request leaves the shared grant the key that an edit under per_user named in %s", async (sent) => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const value = synthetic(), first = await createSecretThroughRoute(db, company.id, synthetic()), second = await createSecretThroughRoute(db, company.id, value);
        const connection = await createConnectionThroughRoute(db, company.id, { config: { url: remote.url }, ...namingInBothLists(first.id) });
        const body = { credentialRefs: [headerRef(second.id)], credentialSecretRefs: sent === "the headers alone" ? [] : [secretRef(second.id, "authorization")] };
        expect((await refreshCatalog(db, connection.id)).status).toBe(200);
        for (const edit of [{ credentialPolicy: "per_user" }, body, { credentialPolicy: "shared" }]) expect((await patchConnection(db, connection.id, edit)).status).toBe(200);
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: value });
        const refused = await tokenRequest(company.id, connection.id);
        expect({ status: refused.status, code: refused.body?.details?.code }).toEqual({ status: 403, code: "broker_not_enabled" });
        expect((await defaultOrganizationGrant(db, connection.id)).credentialSecretRefs.map((ref) => ref.secretId)).toEqual([second.id]);
        // The request installed the app for its own agent only.
        await db.delete(toolConnectionInstalls).where(eq(toolConnectionInstalls.connectionId, connection.id));
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: value });
      } finally {
        await remote.close();
      }
    });

    // One agent's token request, with an install, a run and a profile that allow it.
    async function tokenRequest(companyId: string, connectionId: string) {
      const [agent] = await db.insert(agents).values({
        companyId, name: `Agent ${randomUUID()}`, role: "engineer", adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {},
      }).returning();
      expect((await refreshCatalog(db, connectionId)).status).toBe(200);
      await prepareAgentCall(db, companyId, connectionId, db, { agent: agent!, responsibleUserId: BOARD_USER });
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agent!.id));
      await db.insert(toolConnectionInstalls).values({ companyId, connectionId, targetType: "agent", targetId: agent!.id });
      const [profile] = await db.insert(toolProfiles).values({ companyId, profileKey: `broker-${randomUUID()}`, name: `Broker ${randomUUID()}`, defaultAction: "deny" }).returning();
      await db.insert(toolProfileBindings).values({ companyId, profileId: profile!.id, targetType: "agent", targetId: agent!.id });
      await db.insert(toolProfileEntries).values([
        { companyId, profileId: profile!.id, selectorType: "connection", effect: "include", connectionId },
        { companyId, profileId: profile!.id, selectorType: "tool_name", effect: "include", toolName: "connection_token.mint" },
      ]);
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => {
        req.actor = { type: "agent", agentId: agent!.id, companyId, runId: run!.id, source: "agent_jwt" };
        next();
      });
      app.use("/api", toolAccessRoutes(db));
      app.use(errorHandler);
      return request(app).post(`/api/agents/me/connections/${connectionId}/token`).send({});
    }
  });

  // Remove reads the connection, ends each way to it, archives it and then
  // deletes its keys. A reconnect can commit at any point before that, and one
  // that read the connection before it was archived can still arrive after it.
  describe("53: a reconnect and Remove at once", () => {
    const bindings = async (connectionId: string) => (await db.select().from(companySecretBindings).where(eq(companySecretBindings.targetId, connectionId))).length;

    it.each(["by this release", "by an older release"] as const)("(a key saved %s) wherever in Remove the reconnect lands, no key of the connection stays", async (left) => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const answers: number[] = [];
        for (let reads = 0, landed = true; landed && reads < 40; reads += 1) {
          const connection = await connectionWithOwnKey(company.id, remote.url, "shared", left);
          const gap: Gap = { reader: "edit", copied: false, reads, between: async () => {
            answers.push((await reconnectRequest(db, connection.id, { [HEADER_PATH]: synthetic() })).status);
          } };
          const removed = await request(toolAccessApp(readingAcross(db, gap))).delete(`/api/tool-connections/${connection.id}`);
          expect(removed.status, JSON.stringify(removed.body?.error ?? null)).toBe(200);
          landed = gap.between === null;
          expect({ point: reads, keys: await ownKeysLeft(company.id), bindings: await bindings(connection.id) }).toEqual({ point: reads, keys: [], bindings: 0 });
        }
        // It landed while the connection was still there, and it was refused once it was archived.
        expect(answers.filter((status) => status === 200).length).toBeGreaterThan(2);
        expect(answers.at(-1)).toBe(409);
      } finally {
        await remote.close();
      }
    });

    it("a reconnect that read the connection before it was removed answers 409 and saves no key", async () => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const connection = await connectionWithOwnKey(company.id, remote.url, "shared");
        const gap: Gap = { reader: "edit", copied: false, between: async () => { await removeThroughRoute(connection.id); } };
        const late = await reconnectRequest(readingAcross(db, gap), connection.id, { [HEADER_PATH]: synthetic() });
        expect(gap.between).toBeNull();
        expect({ status: late.status, error: late.body.error, keys: await ownKeysLeft(company.id), bindings: await bindings(connection.id) })
          .toEqual({ status: 409, error: "Archived app connections cannot be reconnected", keys: [], bindings: 0 });
      } finally {
        await remote.close();
      }
    });
  });

  // The same for an edit: Remove takes the keys away, so an edit that read the
  // connection before must neither store anything nor bring the connection back.
  describe("63: an edit and Remove at once", () => {
    const edits = {
      "another key": (row: { id: string }, second: string) => namingInBothLists(second),
      "one more key": (row: { id: string; own: string }, second: string) => ({ credentialSecretRefs: [secretRef(row.own), secretRef(second, EXTRA_HEADER_PATH)] }),
      "a new name": () => ({ name: `Renamed ${randomUUID()}` }),
      "switched on": () => ({ status: "active", enabled: true }),
      "other settings": (row: { url: string }) => ({ config: { url: row.url, note: "synthetic" } }),
    } as const;
    it.each(policies.flatMap((policy) => (Object.keys(edits) as Array<keyof typeof edits>).map((change) => [policy, change] as const)))("(%s, %s) wherever in the edit Remove lands, the edit says that the app was removed or was stored before, and the connection stays removed without a key", async (policy, change) => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const answers = new Set<string>();
        for (let reads = 0, landed = true; landed && reads < 40; reads += 1) {
          const connection = await connectionWithOwnKey(company.id, remote.url, policy);
          const second = await createSecretThroughRoute(db, company.id, synthetic());
          const body = edits[change]({ id: connection.id, own: connection.secretId, url: remote.url }, second.id);
          const gap: Gap = { reader: "edit", copied: false, reads, between: async () => { await removeThroughRoute(connection.id); } };
          const edited = await request(toolAccessApp(readingAcross(db, gap))).patch(`/api/tool-connections/${connection.id}`).send(body);
          landed = gap.between === null;
          if (!landed) break;
          answers.add(`${edited.status} ${edited.body?.details?.code ?? edited.body?.code ?? ""}`.trim());
          // Sent again it would be accepted, and would switch the removed app on.
          if (edited.status === 409) expect(edited.body).toMatchObject({ error: expect.stringMatching(/was removed.*set it up again/), details: expect.not.objectContaining({ retryable: true }) });
          const row = await connectionRow(db, connection.id);
          expect({ moment: reads, status: row.status, enabled: row.enabled, refs: [...row.credentialRefs, ...row.credentialSecretRefs], keys: await ownKeysLeft(company.id) })
            .toEqual({ moment: reads, status: "archived", enabled: false, refs: [], keys: [] });
          expect((await db.select().from(companySecretBindings).where(eq(companySecretBindings.targetId, connection.id))).length).toBe(0);
        }
        expect([...answers].filter((answer) => answer !== "200")).toEqual(["409 connection_removed"]);
      } finally {
        await remote.close();
      }
    }, 120_000);

    // Remove archives the app before it deletes its keys, and empties its
    // lists last. An edit that begins in between finds a key that is gone by
    // the time it is bound.
    it.each(["the key it has", "switched on, the key it has", "switched on"] as const)("(%s) an edit that begins once Remove has closed the app, and that Remove overtakes at any moment, never ends in a server error and leaves no key", async (change) => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const answers = new Set<string>();
        for (let inRemove = 0, landed = true; landed && inRemove < 40; inRemove += 1) {
          for (let inEdit = 0, waiting = true; waiting && inEdit < 20; inEdit += 1) {
            const connection = await connectionWithOwnKey(company.id, remote.url, "shared");
            const body = { ...(change === "the key it has" ? {} : { status: "active", enabled: true }), ...(change === "switched on" ? {} : namingInBothLists(connection.secretId)) };
            const reached = Promise.withResolvers<void>(), removedNow = Promise.withResolvers<void>();
            let editing: Promise<request.Response> | undefined, closed = false;
            // The edit stops at this read until Remove is done, or for as long as Remove itself waits for the edit.
            const inside: Gap = { reader: "edit", copied: false, reads: inEdit, between: async () => {
              reached.resolve();
              await Promise.race([removedNow.promise, new Promise((resolve) => setTimeout(resolve, 700))]);
            } };
            const gap: Gap = { reader: "edit", copied: false, reads: inRemove, between: async () => {
              closed = (await connectionRow(db, connection.id)).status === "archived";
              if (!closed) return;
              editing = Promise.resolve(request(toolAccessApp(readingAcross(db, inside))).patch(`/api/tool-connections/${connection.id}`).send(body));
              await Promise.race([reached.promise, editing]);
            } };
            const removed = await request(toolAccessApp(readingAcross(db, gap))).delete(`/api/tool-connections/${connection.id}`);
            removedNow.resolve();
            expect(removed.status, JSON.stringify(removed.body?.error ?? null)).toBe(200);
            landed = gap.between === null;
            if (!closed) break;
            const edited = await editing!;
            answers.add(`${edited.status} ${edited.body?.details?.code ?? edited.body?.code ?? ""}`.trim());
            waiting = inside.between === null;
            expect(await ownKeysLeft(company.id)).toEqual([]);
          }
        }
        expect([...answers].filter((answer) => Number(answer.slice(0, 3)) >= 500)).toEqual([]);
        if (change !== "switched on") expect([...answers]).toContain("409 connection_removed");
      } finally {
        await remote.close();
      }
    }, 180_000);

    it.each(policies)("(%s) wherever in Remove an edit that names a key made by hand lands, the connection stays removed, its own key is gone and the other one is in no list", async (policy) => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const answers = new Set<number>();
        for (let reads = 0, landed = true; landed && reads < 40; reads += 1) {
          const connection = await connectionWithOwnKey(company.id, remote.url, policy);
          const value = synthetic();
          const second = await createSecretThroughRoute(db, company.id, value);
          const gap: Gap = { reader: "edit", copied: false, reads, between: async () => {
            answers.add((await patchConnection(db, connection.id, namingInBothLists(second.id))).status);
          } };
          const removed = await request(toolAccessApp(readingAcross(db, gap))).delete(`/api/tool-connections/${connection.id}`);
          expect(removed.status, JSON.stringify(removed.body?.error ?? null)).toBe(200);
          landed = gap.between === null;
          const row = await connectionRow(db, connection.id);
          const named = [...row.credentialRefs, ...row.credentialSecretRefs, ...(await allGrants(connection.id)).flatMap((grant) => grant.credentialSecretRefs)];
          expect({ moment: reads, status: row.status, named, keys: await ownKeysLeft(company.id), bindings: await connectionBindings(db, second.id, connection.id) })
            .toEqual({ moment: reads, status: "archived", named: [], keys: [], bindings: [] });
          await expectSecretKept(company.id, second.id, value);
        }
        expect([...answers].filter((status) => status >= 500)).toEqual([]);
      } finally {
        await remote.close();
      }
    }, 120_000);
  });

  // On a per_user connection a reconnect writes the person's own grant.
  describe("64: one person's two reconnects at once, each with the key of another header", () => {
    const before = ["no key", "a key for each header", "a key for the first header"] as const;
    it.each(before.flatMap((had) => (["the first header's key first", "the second header's key first"] as const).map((order) => [had, order] as const)))("(%s before, %s) both keys are stored, and the person's next call carries them", async (had, order) => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        // The connection names the headers; the keys are on the person's grant.
        const shape = await createSecretThroughRoute(db, company.id, synthetic());
        const connection = await createConnectionThroughRoute(db, company.id, {
          config: { url: remote.url }, credentialPolicy: "per_user", credentialRefs: [headerRef(shape.id), headerRef(shape.id, EXTRA_HEADER_PATH, "X-Extra-Key", null)], credentialSecretRefs: [],
        });
        const entered = { authorization: synthetic(), extra: synthetic() };
        // With one key only, the check that follows a reconnect misses the other: the key is saved all the same.
        if (had !== "no key") await reconnectRequest(db, connection.id, { [HEADER_PATH]: synthetic(), ...(had === "a key for each header" ? { [EXTRA_HEADER_PATH]: synthetic() } : {}) });
        const writes = [() => reconnectRequest(db, connection.id, { [HEADER_PATH]: entered.authorization }), () => reconnectRequest(db, connection.id, { [EXTRA_HEADER_PATH]: entered.extra })];
        const answers = await inLockOrder<request.Response>(connection.id, order === "the first header's key first" ? writes : writes.reverse());
        expect(answers.at(-1)!.status, JSON.stringify(answers.at(-1)!.body?.error ?? null)).toBe(200);
        expect(answers.every(({ status, body }) => status === 200 || (status === 422 && (body.details?.code ?? body.code) === "grant_credential_invalid"))).toBe(true);
        const grants = (await allGrants(connection.id)).filter((grant) => grant.kind === "user");
        expect(grants.map((grant) => ({ status: grant.status, paths: grant.credentialSecretRefs.map((ref) => ref.configPath).sort() }))).toEqual([{ status: "active", paths: [HEADER_PATH, EXTRA_HEADER_PATH].sort() }]);
        const call = await prepareAgentCall(db, company.id, connection.id, db, { responsibleUserId: BOARD_USER });
        expect((await call()).status).toBe(200);
        expect(carries(remote.toolCalls().at(-1)!, entered)).toBe(true);
      } finally {
        await remote.close();
      }
    });
  });

  // The shared grant is read under two policies only. An edit that names a key
  // under another one brings the grant along, so a later change of the policy
  // alone finds that key there. Such a change itself writes no key.
  describe("65: a key that an edit names under another policy, and the policy changed back", () => {
    const from = ["shared", "per_user_with_fallback"] as const, by = ["per_user", "per_agent"] as const;
    const sends = {
      "both lists": namingInBothLists,
      "the headers only": (secretId: string) => ({ credentialRefs: [headerRef(secretId)] }),
      "the list of secrets only": (secretId: string) => ({ credentialSecretRefs: [secretRef(secretId)] }),
    } as const;
    const keysNamed = async (connectionId: string) => {
      const row = await connectionRow(db, connectionId);
      return { headers: row.credentialRefs.map((ref) => ref.secretId), secrets: row.credentialSecretRefs.map((ref) => ref.secretId), grant: (await defaultOrganizationGrant(db, connectionId)).credentialSecretRefs.map((ref) => ref.secretId) };
    };
    const edit = async (connectionId: string, body: Record<string, unknown>) => {
      const answer = await patchConnection(db, connectionId, body);
      expect(answer.status, JSON.stringify(answer.body?.details ?? answer.body?.error ?? null)).toBe(200);
    };

    it.each(from.flatMap((policy) => by.flatMap((other) => (Object.keys(sends) as Array<keyof typeof sends>).flatMap((sent) => (["in one edit", "in two edits"] as const).map((steps) => [policy, other, sent, steps] as const)))))("(%s, %s, %s, %s) every reader takes the new key, and Remove finds the earlier one", async (policy, other, sent, steps) => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const connection = await connectionWithOwnKey(company.id, remote.url, policy);
        const value = synthetic(), second = await createSecretThroughRoute(db, company.id, value);
        if (steps === "in two edits") await edit(connection.id, { credentialPolicy: other });
        await edit(connection.id, { ...(steps === "in one edit" ? { credentialPolicy: other } : {}), ...sends[sent](second.id) });
        await edit(connection.id, { credentialPolicy: policy });
        expect(await keysNamed(connection.id)).toEqual({ headers: [second.id], secrets: [second.id], grant: [second.id] });
        await expectRefreshSendsWith(db, connection.id, remote, { authorization: value });
        await expectHealthSendsWith(connection.id, remote, { authorization: value });
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: value });
        await removeThroughRoute(connection.id);
        expect(await ownKeysLeft(company.id)).toEqual([]);
      } finally {
        await remote.close();
      }
    });

    // `authorization` and `credentials.authorization` are one place, whichever list uses which.
    it.each(from.flatMap((policy) => by.flatMap((other) => (["credentials.authorization", "authorization"] as const).flatMap((header) =>
      (["credentials.authorization", "authorization"] as const).map((list) => [policy, other, header, list] as const)))))("(%s, %s) a key named for the header %s and at %s in the list of secrets reaches every reader", async (policy, other, header, list) => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const value = synthetic(), first = await createSecretThroughRoute(db, company.id, synthetic()), second = await createSecretThroughRoute(db, company.id, value);
        const connection = await createConnectionThroughRoute(db, company.id, { config: { url: remote.url }, credentialPolicy: policy, ...namingInBothLists(first.id) });
        await edit(connection.id, { credentialPolicy: other, credentialRefs: [headerRef(second.id, header)], credentialSecretRefs: [secretRef(second.id, list)] });
        await edit(connection.id, { credentialPolicy: policy });
        await expectRefreshSendsWith(db, connection.id, remote, { authorization: value });
        await expectHealthSendsWith(connection.id, remote, { authorization: value });
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: value });
      } finally {
        await remote.close();
      }
    });

    it.each(by)("(%s) of two headers, the one an edit replaced there and the one the way back replaces both go out new", async (other) => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const values = [synthetic(), synthetic(), synthetic(), synthetic()];
        const ids = await Promise.all(values.map(async (value) => (await createSecretThroughRoute(db, company.id, value)).id));
        const two = (first: string, second: string) => ({ credentialRefs: [headerRef(first), headerRef(second, EXTRA_HEADER_PATH, "X-Extra-Key", null)], credentialSecretRefs: [secretRef(first), secretRef(second, EXTRA_HEADER_PATH)] });
        const connection = await createConnectionThroughRoute(db, company.id, { config: { url: remote.url }, ...two(ids[0]!, ids[1]!) });
        await edit(connection.id, { credentialPolicy: other, ...two(ids[2]!, ids[1]!) });
        await edit(connection.id, { credentialPolicy: "shared", ...two(ids[2]!, ids[3]!) });
        await expectRefreshSendsWith(db, connection.id, remote, { authorization: values[2], extra: values[3] });
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: values[2], extra: values[3] });
      } finally {
        await remote.close();
      }
    });

    it.each(by)("(%s) a key an edit takes off there is off the shared grant too, and a revoked grant stays revoked with what it had", async (other) => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const [first, second] = [await createSecretThroughRoute(db, company.id, synthetic()), await createSecretThroughRoute(db, company.id, synthetic())];
        const taken = await createConnectionThroughRoute(db, company.id, { config: { url: remote.url }, ...namingInBothLists(first.id) });
        await edit(taken.id, { credentialPolicy: other, ...KEY_OFF });
        await edit(taken.id, { credentialPolicy: "shared" });
        expect(await keysNamed(taken.id)).toEqual({ headers: [], secrets: [], grant: [] });
        const revoked = await createConnectionThroughRoute(db, company.id, { config: { url: remote.url }, ...namingInBothLists(first.id) });
        const { id: grantId } = await defaultOrganizationGrant(db, revoked.id);
        expect((await request(toolAccessApp(db)).delete(`/api/tool-connections/${revoked.id}/grants/${grantId}`)).status).toBe(200);
        await edit(revoked.id, { credentialPolicy: other, ...namingInBothLists(second.id) });
        await edit(revoked.id, { credentialPolicy: "shared" });
        expect((await allGrants(revoked.id)).filter((grant) => grant.id === grantId || grant.status === "active"))
          .toEqual([expect.objectContaining({ id: grantId, status: "revoked", credentialSecretRefs: [expect.objectContaining({ secretId: first.id })] })]);
      } finally {
        await remote.close();
      }
    });

    // Somebody's own app, for which the company has added an installation with a key of its own.
    async function ownAppWithInstallation(companyId: string, url: string, installationRefs: ReturnType<typeof secretRef>[]) {
      const own = await request(toolAccessApp(db)).post(`/api/companies/${companyId}/tools/apps/connect`).send({ link: url, name: `Own ${randomUUID()}`, grantKind: "user", credentialValues: { [HEADER_PATH]: synthetic() } });
      expect(own.status, JSON.stringify(own.body?.error ?? null)).toBe(201);
      const connectionId = own.body.connectionId as string;
      const finished = await request(toolAccessApp(db)).post(`/api/companies/${companyId}/tools/apps/${connectionId}/finish`)
        .send({ enabledCatalogEntryIds: own.body.catalog.map((entry: { id: string }) => entry.id), askFirstCatalogEntryIds: [], access: "all_agents" });
      expect(finished.status, JSON.stringify(finished.body?.error ?? null)).toBe(200);
      expect((await connectionRow(db, connectionId)).credentialPolicy).toBe("per_user");
      const added = await request(toolAccessApp(db)).post(`/api/tool-connections/${connectionId}/grants/installations`).send({ isDefault: true, credentialSecretRefs: installationRefs });
      expect(added.status, JSON.stringify(added.body?.error ?? null)).toBe(201);
      return connectionId;
    }

    it("a change of the policy alone leaves an installation its own key, and a person's own key off the shared grant", async () => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const value = synthetic(), key = await createSecretThroughRoute(db, company.id, value);
        const connectionId = await ownAppWithInstallation(company.id, remote.url, [secretRef(key.id)]);
        await edit(connectionId, { credentialPolicy: "per_user_with_fallback" });
        await expectCallSucceedsWith(db, company.id, connectionId, remote, { authorization: value });
        const shared = await createConnectionThroughRoute(db, company.id, { config: { url: remote.url }, ...namingInBothLists(key.id) });
        await edit(shared.id, { credentialPolicy: "per_user" });
        await reconnect(db, shared.id, { [HEADER_PATH]: synthetic() });
        await edit(shared.id, { credentialPolicy: "shared" });
        expect((await keysNamed(shared.id)).grant).toEqual([key.id]);
        await expectCallSucceedsWith(db, company.id, shared.id, remote, { authorization: value });
      } finally {
        await remote.close();
      }
    });

    it("an edit there that takes a header off, or names a person's own secret, leaves an installation the keys it has", async () => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const key = await createSecretThroughRoute(db, company.id, synthetic()), replaced = await createSecretThroughRoute(db, company.id, synthetic());
        const own = await createPersonalSecret(db, company.id, synthetic());
        const connectionId = await ownAppWithInstallation(company.id, remote.url, [secretRef(key.id, EXTRA_HEADER_PATH), secretRef(own.id, "headers.x-own-key")]);
        const grantRefs = async () => (await defaultOrganizationGrant(db, connectionId)).credentialSecretRefs.map((ref) => ref.secretId);
        const extra = (secretId: string) => headerRef(secretId, EXTRA_HEADER_PATH, "X-Extra-Key", null);
        await edit(connectionId, { credentialRefs: [extra(own.id)] });
        expect(await grantRefs()).toEqual([key.id, own.id]);
        await edit(connectionId, KEY_OFF);
        expect(await grantRefs()).toEqual([key.id, own.id]);
        // A key named where the installation has none stays off it.
        await edit(connectionId, { credentialRefs: [headerRef(replaced.id)] });
        expect(await grantRefs()).toEqual([key.id, own.id]);
        // A company key named there takes the place, whatever else the installation names.
        await edit(connectionId, { credentialRefs: [extra(replaced.id)] });
        expect(await grantRefs()).toEqual([replaced.id, own.id]);
      } finally {
        await remote.close();
      }
    });
  });

  // A connection whose key a person made by hand, listed once.
  async function connectionWithKey(companyId: string, url: string, policy: (typeof policies)[number]) {
    const { id: secretId } = await createSecretThroughRoute(db, companyId, synthetic());
    const { id } = await createConnectionThroughRoute(db, companyId, { config: { url }, credentialPolicy: policy, ...namingInBothLists(secretId) });
    expect((await refreshCatalog(db, id)).status).toBe(200);
    return { id, secretId };
  }

  describe("66: what a reconnect, a revoked share and an installation leave as they were", () => {
    it.each(policies)("(%s) a reconnect whose new key the app refuses answers with an error, and the key is saved all the same", async (policy) => {
      const company = await companyWithManager();
      const refused = synthetic();
      let refuses = true;
      const remote = await startRecordingMcpServer((headers) => !(refuses && headers.authorization === `Bearer ${refused}`));
      try {
        const connection = await connectionWithKey(company.id, remote.url, policy);
        const answer = await reconnectRequest(db, connection.id, { [HEADER_PATH]: refused });
        expect(answer.status).toBeGreaterThanOrEqual(400);
        const row = await connectionRow(db, connection.id), grant = await defaultOrganizationGrant(db, connection.id);
        const named = [row.credentialRefs[0]!.secretId, row.credentialSecretRefs[0]!.secretId, grant.credentialSecretRefs[0]!.secretId];
        for (const secretId of named) expect(await secretService(db).resolveSecretValue(company.id, secretId, "latest") === refused).toBe(true);
        // Once the app takes the key, everything goes on with it.
        refuses = false;
        await expectRefreshSendsWith(db, connection.id, remote, { authorization: refused });
        await expectCallSucceedsWith(db, company.id, connection.id, remote, { authorization: refused });
      } finally {
        await remote.close();
      }
    });

    it.each(policies)("(%s) a reconnect leaves a revoked shared grant revoked, and an agent's call is refused", async (policy) => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const connection = await connectionWithKey(company.id, remote.url, policy);
        const call = await prepareAgentCall(db, company.id, connection.id);
        const { id: grantId } = await defaultOrganizationGrant(db, connection.id);
        expect((await request(toolAccessApp(db)).delete(`/api/tool-connections/${connection.id}/grants/${grantId}`)).status).toBe(200);
        const before = (await allGrants(connection.id)).find((grant) => grant.id === grantId);
        expect((await reconnectRequest(db, connection.id, { [HEADER_PATH]: synthetic() })).status).toBeLessThan(500);
        const grants = await allGrants(connection.id);
        expect(grants.find((grant) => grant.id === grantId)).toEqual(before);
        expect(grants.filter((grant) => grant.status === "active")).toEqual([]);
        const calls = remote.toolCalls().length;
        const answer = await call();
        expect({ refused: answer.status >= 400 && answer.status < 500, sent: remote.toolCalls().length - calls }).toEqual({ refused: true, sent: 0 });
      } finally {
        await remote.close();
      }
    });

    it.each(policies)("(%s) a person's own secret on an installation is not used: the call is refused and nothing is sent", async (policy) => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const connection = await connectionWithKey(company.id, remote.url, policy);
        const call = await prepareAgentCall(db, company.id, connection.id);
        const own = await createPersonalSecret(db, company.id, synthetic());
        const added = await request(toolAccessApp(db)).post(`/api/tool-connections/${connection.id}/grants/installations`).send({ isDefault: true, credentialSecretRefs: [secretRef(own.id)] });
        expect(added.status, JSON.stringify(added.body?.error ?? null)).toBe(201);
        const before = remote.requestCount();
        const answer = await call();
        expect({ refused: answer.status >= 400 && answer.status < 500, sent: remote.requestCount() - before }).toEqual({ refused: true, sent: 0 });
      } finally {
        await remote.close();
      }
    });
  });

  describe("67: an edit and Revoke at once", () => {
    it.each(policies.flatMap((policy) => (["the edit", "Revoke"] as const).map((outer) => [policy, outer] as const)))("(%s) wherever in %s the other one lands, the shared grant ends revoked, the edit is stored or says to try again, and no call goes out", async (policy, outer) => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        for (let reads = 0, landed = true; landed && reads < 40; reads += 1) {
          const connection = await connectionWithKey(company.id, remote.url, policy);
          const call = await prepareAgentCall(db, company.id, connection.id);
          const { id: grantId } = await defaultOrganizationGrant(db, connection.id);
          const second = await createSecretThroughRoute(db, company.id, synthetic());
          const edit = (on: Db) => request(toolAccessApp(on)).patch(`/api/tool-connections/${connection.id}`).send(namingInBothLists(second.id));
          const revoke = (on: Db) => request(toolAccessApp(on)).delete(`/api/tool-connections/${connection.id}/grants/${grantId}`);
          let inner = 0;
          const gap: Gap = { reader: "edit", copied: false, reads, between: async () => { inner = (await (outer === "the edit" ? revoke(db) : edit(db))).status; } };
          const answer = (await (outer === "the edit" ? edit : revoke)(readingAcross(db, gap))).status;
          landed = gap.between === null;
          if (!landed) break;
          const [edited, revoked] = outer === "the edit" ? [answer, inner] : [inner, answer];
          expect({ moment: reads, edited: [200, 409].includes(edited), revoked }).toEqual({ moment: reads, edited: true, revoked: 200 });
          const row = await connectionRow(db, connection.id);
          const expected = edited === 200 ? second.id : connection.secretId;
          expect({ header: row.credentialRefs[0]?.secretId, secret: row.credentialSecretRefs[0]?.secretId }).toEqual({ header: expected, secret: expected });
          expect((await allGrants(connection.id)).filter((grant) => grant.status !== "revoked")).toEqual([]);
          const calls = remote.toolCalls().length;
          const called = await call();
          expect({ refused: called.status >= 400 && called.status < 500, sent: remote.toolCalls().length - calls }).toEqual({ refused: true, sent: 0 });
        }
      } finally {
        await remote.close();
      }
    }, 120_000);
  });

  // Cognee's address is a saved value beside its key. A key goes on to the
  // tenant it was entered for: whoever names another address enters a key with it.
  describe("54: a saved address and the key that belongs to it", () => {
    const ADDRESS_PATH = "env.COGNEE_BASE_URL", KEY_PATH = "env.COGNEE_API_KEY";
    const refused = ["a reconnect", "setting it up again", "an edit", "an edit after another key", "an edit after the address was taken off", "an edit after the key was taken off",
      "an edit after both were taken off", "an edit that also names another template", "an edit that puts a template to use", "an installation grant", "another connection",
      "another connection with another template"] as const;
    const accepted = ["a reconnect with both", "a reconnect with the same address", "an edit with both", "an edit that sends the lists back", "an edit that puts both back"] as const;

    it.each([...refused.map((way) => [way, "refused"] as const), ...accepted.map((way) => [way, "accepted"] as const)])("(%s) is %s, and each tenant receives only the key entered for it", async (way, outcome) => {
      const company = await companyWithManager();
      await instanceSettingsService(db).updateExperimental({ enableMemoryConnectors: true });
      const tenants: Array<{ host: string; key: string; server: Awaited<ReturnType<typeof startAnsweringServer>> }> = [];
      const sent: string[] = [];
      const nextTenant = async () => {
        const position = tenants.length;
        const server = await startAnsweringServer(200, "[]", (headers) => {
          sent.push(`tenant ${position} with key ${tenants.findIndex((tenant) => tenant.key === headers["x-api-key"])}`);
        });
        tenants.push({ host: `t${randomUUID().slice(0, 8)}.aws.cognee.ai`, key: synthetic(), server });
        return { [ADDRESS_PATH]: `https://${tenants[position]!.host}`, [KEY_PATH]: tenants[position]!.key };
      };
      const options = {
        remoteHttpEndpointLookup: async () => [{ address: "203.0.113.7", family: 4 as const }],
        remoteHttpRequest: async (url: string, init: RequestInit) => {
          const { hostname, pathname, search } = new URL(url);
          return fetch(new URL(`${pathname}${search}`, tenants.find((tenant) => tenant.host === hostname)!.server.url), init);
        },
      };
      const app = boardApp(toolAccessRoutes(db, options));
      try {
        const name = `Cognee ${randomUUID()}`;
        const saved = await nextTenant();
        const connected = await request(app).post(`/api/companies/${company.id}/tools/apps/connect`).send({ galleryKey: "cognee", name, grantKind: "organization", credentialValues: saved });
        expect(connected.status, JSON.stringify(connected.body?.error ?? null)).toBe(201);
        const connectionId = connected.body.connectionId as string;
        const catalog = await request(app).get(`/api/tool-connections/${connectionId}/catalog`);
        const finished = await request(app).post(`/api/companies/${company.id}/tools/apps/${connectionId}/finish`).send({
          enabledCatalogEntryIds: ((catalog.body.catalog ?? catalog.body) as Array<{ id: string }>).map((entry) => entry.id), askFirstCatalogEntryIds: [], access: "all_agents",
        });
        expect(finished.status, JSON.stringify(finished.body?.error ?? null)).toBe(200);
        const other = await nextTenant();
        const refsNow = async () => (await connectionRow(db, connectionId)).credentialSecretRefs.map(({ secretId, configPath }) => secretRef(secretId, configPath));
        const savedRefs = await refsNow();
        const address = savedRefs.find((ref) => ref.configPath === ADDRESS_PATH)!, key = savedRefs.find((ref) => ref.configPath === KEY_PATH)!;
        const otherAddress = secretRef((await createSecretThroughRoute(db, company.id, other[ADDRESS_PATH]!)).id, ADDRESS_PATH);
        const otherKey = secretRef((await createSecretThroughRoute(db, company.id, other[KEY_PATH]!)).id, KEY_PATH);
        const secretsBefore = (await db.select({ id: companySecrets.id }).from(companySecrets).where(eq(companySecrets.companyId, company.id))).length;
        const edit = (credentialSecretRefs: ReturnType<typeof secretRef>[]) => patchConnection(db, connectionId, { credentialSecretRefs });
        const first = async (refs: ReturnType<typeof secretRef>[]) => { expect((await edit(refs)).status).toBe(200); };
        const enter = (credentialValues: Record<string, string>) => request(app).post(`/api/tool-connections/${connectionId}/reconnect`).send({ credentialValues });
        const ways: Record<(typeof refused)[number] | (typeof accepted)[number], () => PromiseLike<request.Response>> = {
          "a reconnect": () => enter({ [ADDRESS_PATH]: other[ADDRESS_PATH]! }),
          "setting it up again": () => request(app).post(`/api/companies/${company.id}/tools/apps/connect`)
            .send({ galleryKey: "cognee", reconnectConnectionId: connectionId, name, grantKind: "organization", credentialValues: { [ADDRESS_PATH]: other[ADDRESS_PATH] } }),
          "an edit": () => edit([otherAddress, key]),
          "an edit after another key": async () => { await first([otherAddress, otherKey]); return edit([otherAddress, key]); },
          "an edit after the address was taken off": async () => { await first([key]); return edit([otherAddress, key]); },
          "an edit after the key was taken off": async () => { await first([address]); return edit([otherAddress, key]); },
          "an edit after both were taken off": async () => { await first([]); return edit([otherAddress, key]); },
          "an edit that also names another template": async () => patchConnection(db, connectionId, {
            config: { ...(await connectionRow(db, connectionId)).config, templateId: "paperclip.synthetic-todo-kv" }, credentialSecretRefs: [otherAddress, key],
          }),
          // A row that names them already, as no edit leaves one now.
          "an edit that puts a template to use": async () => {
            const { config } = await connectionRow(db, connectionId);
            const other = { ...config, templateId: "paperclip.synthetic-todo-kv" };
            await db.update(toolConnections).set({ config: other, transportConfig: other, credentialSecretRefs: [otherAddress, key] }).where(eq(toolConnections.id, connectionId));
            const answer = await patchConnection(db, connectionId, { config });
            await db.update(toolConnections).set({ config, transportConfig: config }).where(eq(toolConnections.id, connectionId));
            return answer;
          },
          "an installation grant": () => request(app).post(`/api/tool-connections/${connectionId}/grants/installations`).send({ isDefault: true, credentialSecretRefs: [otherAddress, key] }),
          "another connection": async () => request(app).post(`/api/companies/${company.id}/tools/connections`).send({
            name: `Other ${randomUUID()}`, transport: "local_stdio", authKind: "api_key", status: "active", enabled: true,
            config: (await connectionRow(db, connectionId)).config, credentialSecretRefs: [otherAddress, key],
          }),
          "another connection with another template": async () => request(app).post(`/api/companies/${company.id}/tools/connections`).send({
            name: `Other ${randomUUID()}`, transport: "local_stdio", authKind: "api_key", status: "active", enabled: true,
            config: { ...(await connectionRow(db, connectionId)).config, templateId: "paperclip.synthetic-todo-kv" }, credentialSecretRefs: [otherAddress, key],
          }),
          "a reconnect with both": () => enter(other),
          "a reconnect with the same address": () => enter({ [ADDRESS_PATH]: saved[ADDRESS_PATH]! }),
          "an edit with both": () => edit([otherAddress, otherKey]),
          "an edit that sends the lists back": async () => { await first([otherAddress, otherKey]); return edit(await refsNow()); },
          "an edit that puts both back": async () => { await first([]); return edit([address, key]); },
        };
        const answer = await ways[way]();
        expect({ status: answer.status, code: answer.body.details?.code ?? answer.body.code ?? null })
          .toEqual(outcome === "refused" ? { status: 409, code: "credential_destination_changed" } : { status: 200, code: null });
        if (outcome === "refused") expect((await db.select({ id: companySecrets.id }).from(companySecrets).where(and(eq(companySecrets.companyId, company.id), ne(companySecrets.status, "deleted")))).length).toBe(secretsBefore);
        if (!way.includes("taken off") || outcome === "accepted") {
          const call = await prepareAgentCall(db, company.id, connectionId, db, { tool: "recall", gatewayOptions: options });
          expect((await call({ query: "synthetic" })).status).toBe(200);
        }
        expect(sent.length).toBeGreaterThan(0);
        expect(sent.filter((entry) => { const [, tenant, , , keyOf] = entry.split(" "); return tenant !== keyOf; })).toEqual([]);
      } finally {
        await instanceSettingsService(db).updateExperimental({ enableMemoryConnectors: false });
        for (const { server } of tenants) await server.close();
      }
    });
  });

  // The key that Arcade's account list is read with stands in the connection's
  // settings, as a value of the person who entered it, and not in a ref.
  describe("55: Remove and the key of an account list", () => {
    it("deletes it with the connection, and leaves the one of another connection", async () => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const app = boardApp(toolAccessRoutes(db, {
          remoteHttpEndpointLookup: async () => [{ address: "203.0.113.7", family: 4 as const }],
          remoteHttpRequest: async (_url: string, init: RequestInit) => fetch(remote.url, init),
        }));
        const withAccountKey = async () => {
          const connection = await createConnectionThroughRoute(db, company.id, { config: { url: remote.url, sourceTemplateKey: "arcade" } });
          const saved = await request(app).put(`/api/tool-connections/${connection.id}/aggregator/discovery`).send({ userId: "person@example.com", apiKey: synthetic() });
          expect(saved.status, JSON.stringify(saved.body?.error ?? null)).toBe(200);
          const { config } = await connectionRow(db, connection.id);
          return { id: connection.id, secretId: (config.aggregatorDiscovery as Record<string, { secretId: string }>)[BOARD_USER]!.secretId };
        };
        const [removed, kept] = [await withAccountKey(), await withAccountKey()];
        await removeThroughRoute(removed.id);
        const left = (await db.select({ id: companySecrets.id }).from(companySecrets)
          .where(and(inArray(companySecrets.id, [removed.secretId, kept.secretId]), ne(companySecrets.status, "deleted")))).map((row) => row.id);
        expect(left).toEqual([kept.secretId]);
      } finally {
        await remote.close();
      }
    });
  });

  // Setup can give an app that nobody signed in to another address while a
  // sign-in at the earlier one is still open in a browser.
  describe("56: a sign-in that is answered after its app got another address", () => {
    it("is refused before the new address's sign-in service hears of it, and a sign-in there works", async () => {
      const company = await companyWithManager();
      const earlier = await startOAuthMcpServer(), later = await startOAuthMcpServer();
      const app = toolAccessApp(db);
      const name = `Signing in ${randomUUID()}`;
      try {
        const connect = async (origin: string, reconnectConnectionId?: string) => {
          const connected = await request(app).post(`/api/companies/${company.id}/tools/apps/connect`)
            .send({ link: `${origin}/mcp`, name, grantKind: "organization", ...(reconnectConnectionId ? { reconnectConnectionId } : {}) });
          expect(connected.status, JSON.stringify(connected.body?.error ?? null)).toBe(201);
          return { id: connected.body.connectionId as string, state: new URL(connected.body.auth.startUrl).searchParams.get("state") };
        };
        const answer = (state: string | null) => request(app).get("/api/tools/oauth/callback").query({ state, code: "synthetic-code" });
        const first = await connect(earlier.origin);
        const second = await connect(later.origin, first.id);
        expect(second.id).toBe(first.id);
        expect((await answer(first.state)).status).toBe(400);
        // The service hands out its token only for a code, and the listing after a sign-in carries that token.
        expect(later.authorizations()).not.toContain(`Bearer ${later.accessToken}`);
        expect((await answer(second.state)).status).toBe(200);
        expect(later.authorizations()).toContain(`Bearer ${later.accessToken}`);
        expect(earlier.authorizations()).not.toContain(`Bearer ${later.accessToken}`);
      } finally {
        await earlier.close();
        await later.close();
      }
    });
  });

  // A server may take several keys, each in a header of its own. They are the
  // connection's equals: its settings name none of them.
  describe("57: a connection with three header keys", () => {
    const HEADERS = [
      { path: "headers.x-account-key", key: "x-account-key" }, { path: "headers.x-project-key", key: "x-project-key" }, { path: "headers.x-user-key", key: "x-user-key" },
    ] as const;
    const replaced = HEADERS[1];

    it.each((["as it was made", "after an edit of the second key", "after a reconnect of the second key"] as const)
      .flatMap((step) => policies.map((policy) => [step, policy] as const)))("(%s, %s) an agent call, a health check and a catalog refresh carry all three, each with its own value", async (step, policy) => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const values = HEADERS.map(() => synthetic());
        const ids: string[] = [];
        for (const value of values) ids.push((await createSecretThroughRoute(db, company.id, value)).id);
        const lists = (secretIds: string[]) => ({
          credentialRefs: HEADERS.map(({ path, key }, index) => headerRef(secretIds[index]!, path, key, null)),
          credentialSecretRefs: HEADERS.map(({ path }, index) => secretRef(secretIds[index]!, path)),
        });
        const connection = await createConnectionThroughRoute(db, company.id, { config: { url: remote.url }, credentialPolicy: policy, ...lists(ids) });
        // What each request carried, as the place of the value among the ones named here: never the value itself.
        const carried = async (send: () => PromiseLike<{ status: number }>) => {
          const before = remote.requestCount();
          const { status } = await send();
          const sent = remote.requestsSince(before).map((entry) => HEADERS.map(({ key }) => named.indexOf(String(entry.headers[key]))).join(" "));
          return { status, sent: [...new Set(sent)] };
        };
        const named = [...values];
        const expectAll = async (places: string) => {
          const check = (route: string) => request(toolAccessApp(db)).post(`/api/tool-connections/${connection.id}/${route}`).send({});
          const call = await prepareAgentCall(db, company.id, connection.id);
          expect({
            call: await carried(() => call()), health: await carried(() => check("health-check")), refresh: await carried(() => check("catalog/refresh")),
          }).toEqual({ call: { status: 200, sent: [places] }, health: { status: 200, sent: [places] }, refresh: { status: 200, sent: [places] } });
        };
        expect((await refreshCatalog(db, connection.id)).status).toBe(200);
        await expectAll("0 1 2");
        if (step === "as it was made") return;
        named.push(synthetic());
        if (step.includes("edit")) {
          const next = await createSecretThroughRoute(db, company.id, named[3]!);
          expect((await patchConnection(db, connection.id, lists([ids[0]!, next.id, ids[2]!]))).status).toBe(200);
        } else await reconnect(db, connection.id, { [replaced.path]: named[3]! });
        await expectAll("0 3 2");
      } finally {
        await remote.close();
      }
    });
  });
  // Where a connection's own sign-in keeps what it signs in with. It writes
  // there by itself: a refresh or a new sign-in writes its tokens, the machine
  // sign-in its client secret and keys, Railway its container key.
  const SIGN_IN_PATHS = [
    "oauth.access_token", "oauth.refresh_token", "oauth.client_secret", "oauth.client_private_key", "oauth.client_private_key_next", "railway.ssh_private_key",
  ] as const;
  const users = ["an environment", "another connection"] as const;

  type Recorder = Pick<Remote, "url" | "requestCount" | "requestsSince">;
  // Lets an environment or another connection use a secret, and returns a check that it still can.
  async function useElsewhere(user: (typeof users)[number], companyId: string, secretId: string, value: string, remote: Recorder) {
    if (user === "an environment") {
      const port = await closedPort();
      const bound = await bindToEnvironment(companyId, port, secretId);
      expect(bound.status, JSON.stringify(bound.body?.error ?? null)).toBe(201);
      return async () => {
        await expectSecretKept(companyId, secretId, value);
        expect((await readInDraftProbe(companyId, port, secretId)).status).toBe(200);
      };
    }
    const other = await createConnectionThroughRoute(db, companyId, { config: { url: remote.url }, ...namingInBothLists(secretId) });
    return async () => {
      await expectSecretKept(companyId, secretId, value);
      await expectHealthSendsWith(other.id, remote, { authorization: value });
    };
  }

  // The edit that names `secretId` at `configPath`, beside what the connection's list holds elsewhere.
  async function nameAt(connectionId: string, configPath: string, secretId: string) {
    const read = await request(toolAccessApp(db)).get(`/api/tool-connections/${connectionId}`);
    expect(read.status).toBe(200);
    const kept = (read.body.credentialSecretRefs as Array<ReturnType<typeof secretRef>>).filter((ref) => ref.configPath !== configPath);
    return patchConnection(db, connectionId, { credentialSecretRefs: [...kept, { ...secretRef(secretId, configPath), required: false }] });
  }
  const answerOf = (response: request.Response) => ({ status: response.status, code: response.body?.details?.code ?? response.body?.code ?? null });
  const IN_USE = { status: 422, code: "sign_in_secret_in_use" };
  const STORED = { status: 200, code: null };

  // An app that a machine signs in to: a sign-in service that gives a token to
  // any client, and notes what each token request was made with. The app takes
  // those tokens, and any key it is told to.
  async function startMachineSignInServer(secrets: Record<string, string>) {
    const signedInWith: string[] = [];
    const accepted = new Set<string>();
    const requests: RecordedRequest[] = [];
    let origin = "";
    const server = createServer((req, res) => {
      const chunks: Buffer[] = [];
      req.on("data", (chunk) => chunks.push(Buffer.from(chunk)));
      req.on("end", () => {
        const body = Buffer.concat(chunks).toString("utf8");
        const pathname = new URL(req.url ?? "/", origin).pathname;
        const json = (value: unknown, status = 200) => {
          res.writeHead(status, { "content-type": "application/json" });
          res.end(JSON.stringify(value));
        };
        if (pathname.startsWith("/.well-known/oauth-protected-resource")) return json({ resource: `${origin}/mcp`, authorization_servers: [origin] });
        if (pathname === "/.well-known/oauth-authorization-server") {
          return json({
            issuer: origin, token_endpoint: `${origin}/token`, grant_types_supported: ["client_credentials"],
            token_endpoint_auth_methods_supported: ["private_key_jwt", "client_secret_basic"], token_endpoint_auth_signing_alg_values_supported: ["ES256"],
          });
        }
        if (pathname === "/token") {
          const basic = decodeURIComponent(Buffer.from(String(req.headers.authorization ?? "").replace(/^Basic /, ""), "base64").toString());
          signedInWith.push(new URLSearchParams(body).has("client_assertion") ? "a signed request"
            : Object.entries(secrets).find(([, value]) => basic.endsWith(`:${value}`))?.[0] ?? "an unknown secret");
          const token = synthetic();
          accepted.add(`Bearer ${token}`);
          return json({ access_token: token, expires_in: 3600, token_type: "Bearer" });
        }
        requests.push({ url: req.url ?? "", headers: req.headers, body: null });
        if (!accepted.has(String(req.headers.authorization))) return json({}, 401);
        const rpc = JSON.parse(body || "{}") as { id?: unknown; method?: string };
        if (rpc.id === undefined) return void res.writeHead(202).end();
        return json({ jsonrpc: "2.0", id: rpc.id, result: rpc.method === "initialize"
          ? { protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "synthetic-machine", version: "0.0.0" } }
          : { tools: [{ name: "list_things", description: "List things", inputSchema: { type: "object", properties: {} }, annotations: { readOnlyHint: true } }] } });
      });
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const address = server.address();
    if (!address || typeof address === "string") throw new Error("Expected a TCP address for the machine sign-in server");
    origin = `http://127.0.0.1:${address.port}`;
    return {
      origin,
      url: `${origin}/mcp`,
      requestCount: () => requests.length,
      requestsSince: (count: number) => requests.slice(count),
      accept: (key: string) => { accepted.add(`Bearer ${key}`); },
      lastSignedInWith: () => signedInWith.at(-1),
      close: () => new Promise<void>((resolve, reject) => {
        server.closeAllConnections();
        server.close((error) => (error ? reject(error) : resolve()));
      }),
    };
  }

  describe("58: the machine sign-in and a secret that something else uses", () => {
    const post = async (route: string, body: Record<string, unknown>, status = 200) => {
      const response = await request(toolAccessApp(db)).post(`/api/${route}`).send(body);
      expect(response.status, JSON.stringify(response.body?.error ?? null)).toBe(status);
      return response.body;
    };
    // A working connection that a machine signs in with its first client secret.
    async function machineConnection(companyId: string, origin: string, clientSecret: string) {
      const created = await post(`companies/${companyId}/tools/machine-sign-in`, {
        link: `${origin}/mcp`, name: `Machine ${randomUUID()}`, authorizationServer: origin, method: "client_secret", clientId: "synthetic-client", clientSecret,
      }, 201);
      const id = created.connectionId as string;
      await post(`tool-connections/${id}/machine-sign-in/test`, {});
      return {
        id,
        secretAt: async (configPath: string) => (await connectionRow(db, id)).credentialSecretRefs.find((ref) => ref.configPath === configPath)?.secretId,
        newClientSecret: (value: string) => post(`tool-connections/${id}/machine-sign-in/rotate`, { method: "client_secret", clientSecret: value }),
        switchToKey: async () => {
          await post(`tool-connections/${id}/machine-sign-in/rotate`, { method: "paperclip_key" });
          await post(`tool-connections/${id}/machine-sign-in/rotate/complete`, {});
        },
        signIn: () => post(`tool-connections/${id}/machine-sign-in/test`, {}),
      };
    }
    const steps = [
      ["a new client secret", "oauth.client_secret", "second"],
      ["the switch to Paperclip's key", "oauth.client_secret", "a signed request"],
      ["a new client secret in place of the keys", "oauth.client_private_key_next", "second"],
      ["a new client secret in place of the keys", "oauth.client_private_key", "second"],
      ["the switch to Paperclip's key", "oauth.client_private_key", "a signed request"],
    ] as const;

    it.each(users.flatMap((user) => steps.map((step) => [user, ...step] as const)))("(%s starts to use it after an edit, %s, %s) the other's secret keeps its value, and the sign-in goes on with its own", async (user, step, configPath, signsInWith) => {
      const company = await companyWithManager();
      const secrets = { first: synthetic(), second: synthetic() };
      const provider = await startMachineSignInServer(secrets);
      try {
        const connection = await machineConnection(company.id, provider.origin, secrets.first);
        const value = synthetic();
        provider.accept(value);
        const { id: secretId } = await createSecretThroughRoute(db, company.id, value);
        expect(answerOf(await nameAt(connection.id, configPath, secretId))).toEqual(STORED);
        const expectUsable = await useElsewhere(user, company.id, secretId, value, provider);
        await giveConnectionStyleKey(db, secretId, "client_secret");

        if (step.startsWith("the switch")) await connection.switchToKey();
        else await connection.newClientSecret(secrets.second);

        await expectUsable();
        expect((await connectionRow(db, connection.id)).credentialSecretRefs.map((ref) => ref.secretId)).not.toContain(secretId);
        await connection.signIn();
        expect(provider.lastSignedInWith()).toBe(signsInWith);
        await removeThroughRoute(connection.id);
        await expectUsable();
      } finally {
        await provider.close();
      }
    });

    it.each(["active", "revoked"] as const)("(shared grant %s) a client secret that only this connection uses is replaced in place, and goes with the switch to Paperclip's key", async (grant) => {
      const company = await companyWithManager();
      const secrets = { first: synthetic(), second: synthetic() };
      const provider = await startMachineSignInServer(secrets);
      try {
        const connection = await machineConnection(company.id, provider.origin, secrets.first);
        const own = (await connection.secretAt("oauth.client_secret"))!;
        if (grant === "revoked") {
          const shared = await defaultOrganizationGrant(db, connection.id);
          expect((await request(toolAccessApp(db)).delete(`/api/tool-connections/${connection.id}/grants/${shared.id}`)).status).toBe(200);
        }
        await connection.newClientSecret(secrets.second);
        expect(await connection.secretAt("oauth.client_secret")).toBe(own);
        await expectSecretKept(company.id, own, secrets.second, 2);
        await connection.switchToKey();
        expect(await db.select().from(companySecrets).where(eq(companySecrets.id, own))).toEqual([]);
        const key = (await connection.secretAt("oauth.client_private_key"))!;
        await connection.switchToKey();
        expect(await connection.secretAt("oauth.client_private_key")).toBe(key);
        await connection.newClientSecret(secrets.first);
        expect(await db.select().from(companySecrets).where(eq(companySecrets.id, key))).toEqual([]);
        await removeThroughRoute(connection.id);
        expect(await ownKeysLeft(company.id)).toEqual([]);
      } finally {
        await provider.close();
      }
    });

    it("a connection that is not active signs in with its own new secret as well", async () => {
      const company = await companyWithManager();
      const secrets = { first: synthetic(), second: synthetic() };
      const provider = await startMachineSignInServer(secrets);
      try {
        const connection = await machineConnection(company.id, provider.origin, secrets.first);
        const { id: secretId } = await createSecretThroughRoute(db, company.id, synthetic());
        expect((await patchConnection(db, connection.id, { status: "disabled", enabled: false })).status).toBe(200);
        expect(answerOf(await nameAt(connection.id, "oauth.client_secret", secretId))).toEqual(STORED);
        await connection.newClientSecret(secrets.second);
        await connection.signIn();
        expect(provider.lastSignedInWith()).toBe("second");
      } finally {
        await provider.close();
      }
    });

    it.each(["a new client secret", "the switch to Paperclip's key"] as const)("(%s) a secret made by hand, and one that a header of the connection carries, keep their value", async (step) => {
      const company = await companyWithManager();
      const secrets = { first: synthetic(), second: synthetic() };
      const provider = await startMachineSignInServer(secrets);
      try {
        for (const carried of [false, true]) {
          const connection = await machineConnection(company.id, provider.origin, secrets.first);
          const value = synthetic();
          const { id: secretId } = await createSecretThroughRoute(db, company.id, value);
          if (carried) {
            const { credentialRefs } = (await request(toolAccessApp(db)).get(`/api/tool-connections/${connection.id}`)).body;
            expect((await patchConnection(db, connection.id, { credentialRefs: [...credentialRefs, headerRef(secretId, EXTRA_HEADER_PATH, "x-extra-key", null)] })).status).toBe(200);
          }
          expect(answerOf(await nameAt(connection.id, "oauth.client_secret", secretId))).toEqual(STORED);
          if (carried) await giveConnectionStyleKey(db, secretId, "client_secret");
          if (step.startsWith("the switch")) await connection.switchToKey();
          else await connection.newClientSecret(secrets.second);
          await expectSecretKept(company.id, secretId, value);
          expect(await connection.secretAt("oauth.client_secret")).not.toBe(secretId);
          if (carried) expect(await connection.secretAt(EXTRA_HEADER_PATH)).toBe(secretId);
        }
      } finally {
        await provider.close();
      }
    });
  });

  describe("59: an edit that names a secret where the connection's own sign-in writes", () => {
    it.each(SIGN_IN_PATHS.flatMap((path) => users.map((user) => [path, user] as const)))("(%s, %s) is refused while something else uses the secret, and stores one that nothing else uses", async (path, user) => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const connection = await createConnectionThroughRoute(db, company.id, { config: { url: remote.url } });
        const value = synthetic();
        const { id: secretId } = await createSecretThroughRoute(db, company.id, value);
        const expectUsable = await useElsewhere(user, company.id, secretId, value, remote);
        const before = await connectionRow(db, connection.id);
        expect(answerOf(await nameAt(connection.id, path, secretId))).toEqual(IN_USE);
        if (path === "oauth.access_token") expect(answerOf(await patchConnection(db, connection.id, { credentialRefs: [headerRef(secretId, path)] }))).toEqual(IN_USE);
        expect((await connectionRow(db, connection.id)).credentialSecretRefs).toEqual(before.credentialSecretRefs);
        await expectUsable();
        const unused = await createSecretThroughRoute(db, company.id, synthetic());
        expect(answerOf(await nameAt(connection.id, path, unused.id))).toEqual(STORED);
      } finally {
        await remote.close();
      }
    });

    it("stores a secret that another connection has had until an edit took it off", async () => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const { id: secretId } = await createSecretThroughRoute(db, company.id, synthetic());
        const [earlier, connection] = [
          await createConnectionThroughRoute(db, company.id, { config: { url: remote.url }, ...namingInBothLists(secretId) }),
          await createConnectionThroughRoute(db, company.id, { config: { url: remote.url } }),
        ];
        expect(answerOf(await nameAt(connection.id, "oauth.client_secret", secretId))).toEqual(IN_USE);
        expect((await patchConnection(db, earlier.id, KEY_OFF)).status).toBe(200);
        expect(answerOf(await nameAt(connection.id, "oauth.client_secret", secretId))).toEqual(STORED);
      } finally {
        await remote.close();
      }
    });

    it("goes by what the edit adds: a list that names such a secret there already can be sent back", async () => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const value = synthetic();
        const { id: secretId } = await createSecretThroughRoute(db, company.id, value);
        const expectUsable = await useElsewhere("an environment", company.id, secretId, value, remote);
        const connection = await createConnectionThroughRoute(db, company.id, { config: { url: remote.url }, credentialSecretRefs: [oauthClientSecretRef(secretId)] });
        const { credentialSecretRefs } = (await request(toolAccessApp(db)).get(`/api/tool-connections/${connection.id}`)).body;
        expect(answerOf(await patchConnection(db, connection.id, { credentialSecretRefs }))).toEqual(STORED);
        expect(answerOf(await nameAt(connection.id, "oauth.client_private_key", secretId))).toEqual(IN_USE);
        await expectUsable();
      } finally {
        await remote.close();
      }
    });

    it.each((["oauth.access_token", "oauth.refresh_token"] as const).flatMap((path) => (["a refresh", "a new sign-in"] as const).map((step) => [path, step] as const)))("(%s, then %s) an older sign-in's connection goes on with its own tokens, and an environment with its key", async (path, step) => {
      const company = await companyWithManager();
      const provider = await startOAuthMcpServer();
      const remote = await startRecordingMcpServer();
      const app = toolAccessApp(db);
      try {
        const connected = await request(app).post(`/api/companies/${company.id}/tools/apps/connect`)
          .send({ link: `${provider.origin}/mcp`, name: `Signed in ${randomUUID()}`, grantKind: "organization" });
        expect(connected.status, JSON.stringify(connected.body?.error ?? null)).toBe(201);
        const connectionId = connected.body.connectionId as string;
        const answer = async (startUrl: string) => {
          const completed = await request(app).get("/api/tools/oauth/callback")
            .query({ state: new URL(startUrl).searchParams.get("state"), code: "synthetic-code", iss: provider.origin });
          expect(completed.status, JSON.stringify(completed.body?.error ?? null)).toBe(200);
          return completed;
        };
        const completed = await answer(connected.body.auth.startUrl);
        expect((await request(app).post(`/api/companies/${company.id}/tools/apps/${connectionId}/finish`)
          .send({ enabledCatalogEntryIds: completed.body.catalog.map((entry: { id: string }) => entry.id), askFirstCatalogEntryIds: [], access: "all_agents" })).status).toBe(200);
        await asAnOlderSignInLeftIt(connectionId);
        const value = synthetic();
        const { id: secretId } = await createSecretThroughRoute(db, company.id, value);
        const expectUsable = await useElsewhere("an environment", company.id, secretId, value, remote);

        const edit = answerOf(await nameAt(connectionId, path, secretId));
        if (step === "a refresh") {
          provider.refuseIssuedTokens();
          expect((await request(app).post(`/api/tool-connections/${connectionId}/health-check`).send({})).status).toBe(200);
          expect(provider.receivedRefreshTokens()).toEqual([provider.refreshToken]);
        } else {
          const started = await request(app).post(`/api/tools/oauth/${connectionId}/start`).send({});
          expect(started.status, JSON.stringify(started.body?.error ?? null)).toBe(200);
          await answer(started.body.authorizationUrl ?? started.body.startUrl);
        }
        await expectUsable();
        expect(edit).toEqual(IN_USE);
      } finally {
        await provider.close();
        await remote.close();
      }
    });
  });

  describe("60: taking Railway's container key off", () => {
    it.each(["an environment uses it too", "another connection uses it too", "nothing else uses it", "Railway's setup made it"] as const)("(%s) a key that something else uses stays with it, and one of Railway's own is deleted", async (use) => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      const app = boardApp(toolAccessRoutes(db, {
        remoteHttpEndpointLookup: async () => [{ address: "203.0.113.7", family: 4 }],
        remoteHttpRequest: (url, init) => fetch(new URL(url).hostname.endsWith(".railway.com") ? remote.url : url, init),
      }));
      try {
        const first = await createSecretThroughRoute(db, company.id, synthetic());
        const created = await request(app).post(`/api/companies/${company.id}/tools/connections`).send({
          name: `Railway ${randomUUID()}`, transport: "mcp_remote", authKind: "oauth", status: "active", enabled: true, credentialPolicy: "shared",
          config: { url: "https://mcp.railway.com", sourceTemplateKey: "railway", connectionMethodKey: "mcp-oauth" }, ...namingInBothLists(first.id),
        });
        expect(created.status, JSON.stringify(created.body)).toBe(201);
        const connectionId = created.body.id as string;
        const ssh = async (action: "prepare" | "remove") => {
          const response = await request(app).post(`/api/tool-connections/${connectionId}/railway/ssh`).send({ action, grantId: (await defaultOrganizationGrant(db, connectionId)).id });
          expect(response.status, JSON.stringify(response.body?.error ?? null)).toBe(200);
        };
        const atKeyPath = async () => (await defaultOrganizationGrant(db, connectionId)).credentialSecretRefs.find((ref) => ref.configPath === "railway.ssh_private_key")?.secretId;
        const value = synthetic();
        let expectUsable: (() => Promise<void>) | null = null;
        if (use === "Railway's setup made it") await ssh("prepare");
        else {
          const { id: secretId } = await createSecretThroughRoute(db, company.id, value);
          expect(answerOf(await nameAt(connectionId, "railway.ssh_private_key", secretId))).toEqual(STORED);
          if (use === "an environment uses it too") expectUsable = await useElsewhere("an environment", company.id, secretId, value, remote);
          else if (use === "another connection uses it too") {
            const other = await createConnectionThroughRoute(db, company.id, { config: { url: "https://mcp.railway.com" }, ...namingInBothLists(secretId) });
            expectUsable = async () => {
              await expectSecretKept(company.id, secretId, value);
              const before = remote.requestCount();
              expect((await request(app).post(`/api/tool-connections/${other.id}/health-check`).send({})).status).toBe(200);
              expect(remote.requestsSince(before).every((entry) => carries(entry, { authorization: value }))).toBe(true);
            };
          }
          await giveConnectionStyleKey(db, secretId, "railway_ssh_private_key");
        }
        const key = (await atKeyPath())!;
        expect(key).toBeTruthy();
        await ssh("remove");
        if (expectUsable) await expectUsable();
        else expect(await db.select().from(companySecrets).where(eq(companySecrets.id, key))).toEqual([]);
        const connection = await connectionRow(db, connectionId);
        expect([await atKeyPath(), ...connection.credentialSecretRefs.map((ref) => ref.secretId)]).toEqual([undefined, first.id]);
      } finally {
        await remote.close();
      }
    });
  });

  // A connection's own sign-in, its renewal, the registration of its client and
  // the sharing of a personal sign-in each read the connection, ask a service,
  // and then write lists of keys. Another header's key may be replaced
  // meanwhile. Wherever that lands, the connection, its shared grant and the
  // next call go on with the new key and with the token the sign-in just got.
  describe("61: another header's key that is replaced while the connection's own sign-in writes", () => {
    const EXTRA_HEADER = "x-extra-key";
    type Provider = Awaited<ReturnType<typeof startOAuthMcpServer>>;
    type Write = "a reconnect" | "an edit";
    const extraKey = <T extends { configPath?: string; name?: string; secretId: string }>(refs: T[]) =>
      refs.find((ref) => (ref.configPath ?? ref.name) === EXTRA_HEADER_PATH)?.secretId;

    // Signs in to the app, and lets every agent use it.
    async function signedIn(companyId: string, provider: Provider, grantKind: "organization" | "user" = "organization") {
      const app = toolAccessApp(db);
      const connected = await request(app).post(`/api/companies/${companyId}/tools/apps/connect`)
        .send({ link: `${provider.origin}/mcp`, name: `Signed in ${randomUUID()}`, grantKind });
      expect(connected.status, JSON.stringify(connected.body?.error ?? null)).toBe(201);
      const connectionId = connected.body.connectionId as string;
      const completed = await answerSignIn(app, provider, connected.body.auth.startUrl);
      expect(completed.status, JSON.stringify(completed.body?.error ?? null)).toBe(200);
      if (grantKind === "organization") await finish(companyId, connectionId, completed.body.catalog);
      return connectionId;
    }
    const answerSignIn = (app: express.Express, provider: Provider, startUrl: string) => request(app).get("/api/tools/oauth/callback")
      .query({ state: new URL(startUrl).searchParams.get("state"), code: "synthetic-code", iss: provider.origin });
    async function finish(companyId: string, connectionId: string, catalog: Array<{ id: string }>) {
      const finished = await request(toolAccessApp(db)).post(`/api/companies/${companyId}/tools/apps/${connectionId}/finish`)
        .send({ enabledCatalogEntryIds: catalog.map((entry) => entry.id), askFirstCatalogEntryIds: [], access: "all_agents" });
      expect(finished.status, JSON.stringify(finished.body?.error ?? null)).toBe(200);
    }
    async function startSignIn(app: express.Express, connectionId: string, asCurrentUser = false) {
      const started = await request(app).post(`/api/tools/oauth/${connectionId}/start`).send(asCurrentUser ? { asCurrentUser } : {});
      return { status: started.status, error: started.body?.error, url: (started.body.authorizationUrl ?? started.body.startUrl) as string };
    }

    // Puts a second header on the connection, whose key a person made by hand.
    async function addExtraHeader(companyId: string, connectionId: string) {
      const { id } = await createSecretThroughRoute(db, companyId, synthetic());
      const row = await connectionRow(db, connectionId);
      const added = await patchConnection(db, connectionId, {
        credentialRefs: [...row.credentialRefs, headerRef(id, EXTRA_HEADER_PATH, EXTRA_HEADER, null)],
        credentialSecretRefs: [...row.credentialSecretRefs, secretRef(id, EXTRA_HEADER_PATH)],
      });
      expect(added.status, JSON.stringify(added.body?.error ?? null)).toBe(200);
    }

    // Starts the write that replaces that key, and waits until it is stored.
    // What a reconnect does after that, its checks of the app, may wait for the
    // sign-in it met, so its answer is read later.
    async function replaceExtraKey(write: Write, companyId: string, connectionId: string) {
      const value = synthetic();
      const row = await connectionRow(db, connectionId);
      const earlier = extraKey(row.credentialSecretRefs);
      let answer: Promise<request.Response>;
      if (write === "a reconnect") answer = Promise.resolve(reconnectRequest(db, connectionId, { [EXTRA_HEADER_PATH]: value }));
      else {
        const { id } = await createSecretThroughRoute(db, companyId, value);
        const swap = <T extends { secretId: string }>(refs: T[]) => refs.map((ref) => ref.secretId === earlier ? { ...ref, secretId: id } : ref);
        answer = Promise.resolve(patchConnection(db, connectionId, { credentialRefs: swap(row.credentialRefs), credentialSecretRefs: swap(row.credentialSecretRefs) }));
      }
      let settled = false;
      const done = () => { settled = true; };
      answer.then(done, done);
      while (!settled && extraKey((await connectionRow(db, connectionId)).credentialSecretRefs) === earlier) await new Promise((resolve) => setImmediate(resolve));
      return { value, status: async () => (await answer).status };
    }

    async function expire(connectionId: string) {
      const past = new Date(Date.now() - 3_600_000).toISOString();
      const setExpiry = (name: string) => sql`jsonb_set(${sql.raw(name)}, '{oauth,expiresAt}', ${JSON.stringify(past)}::jsonb)`;
      await db.update(toolConnections).set({ config: setExpiry("config"), transportConfig: setExpiry("transport_config") }).where(eq(toolConnections.id, connectionId));
      await db.update(connectionGrants).set({ providerTenant: sql`jsonb_set(provider_tenant, '{oauth,accessTokenExpiresAt}', ${JSON.stringify(past)}::jsonb)` })
        .where(and(eq(connectionGrants.connectionId, connectionId), eq(connectionGrants.status, "active")));
    }

    // Which key each list names now: the value just entered, or another one.
    async function keysNow(companyId: string, connectionId: string, entered: string) {
      const read = async (secretId: string | undefined) => secretId === undefined ? "none"
        : await secretService(db).resolveSecretValue(companyId, secretId, "latest") === entered ? "the new key" : "another key";
      const row = await connectionRow(db, connectionId);
      const [grant] = await db.select().from(connectionGrants).where(and(
        eq(connectionGrants.connectionId, connectionId), eq(connectionGrants.kind, "organization"), eq(connectionGrants.isDefault, true)));
      return {
        header: await read(extraKey(row.credentialRefs)), secret: await read(extraKey(row.credentialSecretRefs)),
        ...(grant ? { sharedGrant: await read(extraKey(grant.credentialSecretRefs)) } : {}),
      };
    }
    const sent = (provider: Provider, entered: string, token: string) => provider.received().map((headers) => ({
      token: headers.authorization === `Bearer ${token}` ? "its token" : "another token", key: headers[EXTRA_HEADER] === entered ? "the new key" : "another key",
    })).at(-1);
    const EVERYWHERE = { header: "the new key", secret: "the new key", sharedGrant: "the new key" };
    const ITS_OWN = { token: "its token", key: "the new key" };
    const renewingGateway = () => ({ gatewayOptions: { oauthGrantRefresher: (input: Parameters<ReturnType<typeof toolAccessService>["refreshOAuthGrantCredentials"]>[0]) =>
      toolAccessService(db).refreshOAuthGrantCredentials(input) } });
    async function expectAgentCallCarries(companyId: string, connectionId: string, provider: Provider, entered: string, token: string) {
      const answer = await (await prepareAgentCall(db, companyId, connectionId, db, renewingGateway()))({});
      expect(answer.status, JSON.stringify(answer.body?.error ?? null)).toBe(200);
      expect(sent(provider, entered, token)).toEqual(ITS_OWN);
    }

    type Case = { companyId: string; connectionId: string; provider: Provider; providerSays: { signInEnded: boolean } };
    type Road = {
      grantKind?: "user"; writes?: Write[];
      before?: (at: Case) => Promise<unknown>;
      run: (at: Case, app: express.Express, prepared: unknown) => PromiseLike<{ status: number }>;
      answers: number[]; after: (at: Case, entered: string) => Promise<void>;
    };
    const healthCheck = ({ connectionId }: Case, app: express.Express) => request(app).post(`/api/tool-connections/${connectionId}/health-check`).send({});
    const revokeSharedGrant = async ({ connectionId }: Case) => {
      const shared = await defaultOrganizationGrant(db, connectionId);
      expect((await request(toolAccessApp(db)).delete(`/api/tool-connections/${connectionId}/grants/${shared.id}`)).status).toBe(200);
    };
    const signInAgain = async ({ connectionId, provider }: Case) => {
      const app = toolAccessApp(db);
      const answer = await answerSignIn(app, provider, (await startSignIn(app, connectionId)).url);
      expect(answer.status, JSON.stringify(answer.body?.error ?? null)).toBe(200);
    };
    const shareWith = (grantKind: "organization" | "user") => ({ companyId, connectionId }: Case, app: express.Express) =>
      request(app).post(`/api/companies/${companyId}/tools/apps/${connectionId}/finalize-oauth-access`).send({ grantKind });
    const callCarries = (token: "accessToken" | "refreshedToken") => async (at: Case, entered: string) => {
      expect(await keysNow(at.companyId, at.connectionId, entered)).toEqual(EVERYWHERE);
      await expectAgentCallCarries(at.companyId, at.connectionId, at.provider, entered, at.provider[token]);
    };
    const roads: Record<string, Road> = {
      "a check renews the sign-in": {
        before: (at) => expire(at.connectionId), run: healthCheck, answers: [200], after: callCarries("refreshedToken"),
      },
      "a check finds that the sign-in has ended": {
        before: async (at) => { await expire(at.connectionId); at.providerSays.signInEnded = true; }, run: healthCheck, answers: [422, 502],
        after: async (at, entered) => {
          // An edit brings only an active shared grant into line. One whose sign-in has ended gets the key with the next sign-in.
          expect(await keysNow(at.companyId, at.connectionId, entered)).toMatchObject({ header: "the new key", secret: "the new key" });
          expect((await connectionRow(db, at.connectionId)).credentialSecretRefs.map((ref) => ref.configPath)).toEqual([EXTRA_HEADER_PATH]);
          await signInAgain(at);
          await callCarries("accessToken")(at, entered);
        },
      },
      "a check renews the connection's own sign-in, its shared grant revoked": {
        before: async (at) => { await revokeSharedGrant(at); await expire(at.connectionId); }, run: healthCheck, answers: [200],
        after: async (at, entered) => {
          expect(await keysNow(at.companyId, at.connectionId, entered)).toEqual({ header: "the new key", secret: "the new key" });
          expect((await healthCheck(at, toolAccessApp(db))).status).toBe(200);
          expect(sent(at.provider, entered, at.provider.refreshedToken)).toEqual(ITS_OWN);
        },
      },
      "a check finds that the connection's own sign-in has ended, its shared grant revoked": {
        before: async (at) => { await revokeSharedGrant(at); await expire(at.connectionId); at.providerSays.signInEnded = true; }, run: healthCheck, answers: [422, 502],
        after: async (at, entered) => {
          expect(await keysNow(at.companyId, at.connectionId, entered)).toEqual({ header: "the new key", secret: "the new key" });
          await signInAgain(at);
          await callCarries("accessToken")(at, entered);
        },
      },
      "somebody signs in again": {
        before: async (at) => (await startSignIn(toolAccessApp(db), at.connectionId)).url,
        run: (at, app, startUrl) => answerSignIn(app, at.provider, startUrl as string), answers: [200], after: callCarries("accessToken"),
      },
      "a person signs in again": {
        grantKind: "user", writes: ["an edit"], before: async (at) => (await startSignIn(toolAccessApp(db), at.connectionId, true)).url,
        run: (at, app, startUrl) => answerSignIn(app, at.provider, startUrl as string), answers: [200],
        after: async (at, entered) => {
          expect(await keysNow(at.companyId, at.connectionId, entered)).toEqual({ header: "the new key", secret: "the new key" });
        },
      },
      "a client is registered for the next sign-in": {
        run: (at, app) => startSignIn(app, at.connectionId), answers: [200], after: callCarries("accessToken"),
      },
      "a person shares the sign-in": {
        grantKind: "user", writes: ["an edit"], run: shareWith("organization"), answers: [200],
        after: async (at, entered) => {
          await finish(at.companyId, at.connectionId, (await request(toolAccessApp(db)).get(`/api/tool-connections/${at.connectionId}/catalog`)).body.catalog);
          await callCarries("accessToken")(at, entered);
        },
      },
      "a person keeps the sign-in": {
        grantKind: "user", writes: ["an edit"], run: shareWith("user"), answers: [200],
        after: async (at, entered) => {
          expect(await keysNow(at.companyId, at.connectionId, entered)).toEqual({ header: "the new key", secret: "the new key" });
        },
      },
    };

    async function signedInCase(companyId: string, road: Road): Promise<Case & { close: () => Promise<void> }> {
      const providerSays = { signInEnded: false };
      const provider = await startOAuthMcpServer({ endSignIn: () => providerSays.signInEnded });
      const connectionId = await signedIn(companyId, provider, road.grantKind);
      await addExtraHeader(companyId, connectionId);
      return { companyId, connectionId, provider, providerSays, close: provider.close };
    }

    it.each(Object.entries(roads).flatMap(([name, road]) => (road.writes ?? (["a reconnect", "an edit"] as const)).map((write) => [name, write] as const)))("(%s) wherever in it %s lands, both are stored", async (name, write) => {
      const road = roads[name]!;
      const company = await companyWithManager();
      for (let reads = 0, landed = true; landed && reads < 40; reads += 1) {
        const at = await signedInCase(company.id, road);
        try {
          const prepared = await road.before?.(at);
          let written: Awaited<ReturnType<typeof replaceExtraKey>> | null = null;
          const gap: Gap = { reader: "edit", copied: false, reads, between: async () => { written = await replaceExtraKey(write, company.id, at.connectionId); } };
          const answer = await road.run(at, toolAccessApp(readingAcross(db, gap)), prepared);
          landed = gap.between === null;
          if (!landed) break;
          const { value, status } = written!;
          expect({ moment: reads, road: road.answers.includes(answer.status) ? "as it should" : answer.status, write: [200, 422, 502].includes(await status()) })
            .toEqual({ moment: reads, road: "as it should", write: true });
          await road.after(at, value);
        } finally {
          await at.close();
        }
      }
    }, 240_000);

    // The other way round: the sign-in is renewed inside the write that replaces the key.
    it.each((["a check renews the sign-in", "a check renews the connection's own sign-in, its shared grant revoked"] as const)
      .flatMap((name) => (["a reconnect", "an edit"] as const).map((write) => [write, name] as const)))("(%s) wherever in it %s, both are stored", async (write, name) => {
      const road = roads[name]!;
      const company = await companyWithManager();
      for (let reads = 0, landed = true; landed && reads < 40; reads += 1) {
        const at = await signedInCase(company.id, road);
        try {
          await road.before?.(at);
          const value = synthetic();
          const { id } = await createSecretThroughRoute(db, company.id, value);
          const row = await connectionRow(db, at.connectionId);
          const swap = <T extends { secretId: string }>(refs: T[]) => refs.map((ref) => ref.secretId === extraKey(row.credentialSecretRefs) ? { ...ref, secretId: id } : ref);
          let renewed = 0, stored = false;
          // Once its key is stored, a reconnect checks the app, and renews the sign-in itself.
          const gap: Gap = { reader: "edit", copied: false, reads, between: async () => {
            stored = extraKey((await connectionRow(db, at.connectionId)).credentialSecretRefs) !== extraKey(row.credentialSecretRefs);
            if (!stored) renewed = (await road.run(at, toolAccessApp(db), undefined)).status;
          } };
          const app = toolAccessApp(readingAcross(db, gap));
          const answer = write === "a reconnect"
            ? await request(app).post(`/api/tool-connections/${at.connectionId}/reconnect`).send({ credentialValues: { [EXTRA_HEADER_PATH]: value } })
            : await request(app).patch(`/api/tool-connections/${at.connectionId}`).send({ credentialRefs: swap(row.credentialRefs), credentialSecretRefs: swap(row.credentialSecretRefs) });
          landed = gap.between === null && !stored;
          if (!landed) break;
          expect({ moment: reads, renewed, write: answer.status }).toEqual({ moment: reads, renewed: 200, write: 200 });
          await road.after(at, value);
        } finally {
          await at.close();
        }
      }
    }, 240_000);

    it("a person's two first sign-ins that return at once both succeed, on one grant", async () => {
      const company = await companyWithManager();
      const provider = await startOAuthMcpServer();
      try {
        const app = toolAccessApp(db);
        const connected = await request(app).post(`/api/companies/${company.id}/tools/apps/connect`).send({ link: `${provider.origin}/mcp`, name: `Twice ${randomUUID()}`, grantKind: "user" });
        expect(connected.status, JSON.stringify(connected.body?.error ?? null)).toBe(201);
        const connectionId = connected.body.connectionId as string;
        const second = await startSignIn(app, connectionId, true);
        expect(second.status, second.error).toBe(200);
        const answers = await inLockOrder<request.Response>(connectionId, [() => answerSignIn(app, provider, connected.body.auth.startUrl), () => answerSignIn(app, provider, second.url)]);
        expect(answers.map((answer) => answer.status)).toEqual([200, 200]);
        expect((await allGrants(connectionId)).filter((grant) => grant.kind === "user")).toEqual([expect.objectContaining({ status: "active" })]);
      } finally {
        await provider.close();
      }
    }, 60_000);

    // An edit that read the connection while the renewal was under way, and is
    // stored after it, leaves the connection with the renewed sign-in.
    it.each(["another key", "a new name only"] as const)("an edit (%s) that began during a renewal of the connection's own sign-in and ends after it keeps the renewed sign-in", async (change) => {
      const company = await companyWithManager();
      let onRefresh: (() => Promise<void>) | null = null;
      const provider = await startOAuthMcpServer({ onRefresh: async () => onRefresh?.() });
      try {
        const connectionId = await signedIn(company.id, provider);
        await addExtraHeader(company.id, connectionId);
        const at: Case = { companyId: company.id, connectionId, provider, providerSays: { signInEnded: false } };
        await revokeSharedGrant(at);
        await expire(connectionId);
        const value = synthetic();
        const { id } = await createSecretThroughRoute(db, company.id, value);
        const row = await connectionRow(db, connectionId);
        const swap = <T extends { secretId: string }>(refs: T[]) => refs.map((ref) => ref.secretId === extraKey(row.credentialSecretRefs) ? { ...ref, secretId: id } : ref);
        let answerRenewal = () => {};
        const asked = new Promise<void>((resolve) => { onRefresh = () => new Promise<void>((answer) => { answerRenewal = answer; resolve(); }); });
        const renewal = Promise.resolve(healthCheck(at, toolAccessApp(db)));
        await asked;
        const gap: Gap = { reader: "edit", copied: false, between: async () => { answerRenewal(); expect((await renewal).status).toBe(200); } };
        const edited = await request(toolAccessApp(readingAcross(db, gap))).patch(`/api/tool-connections/${connectionId}`)
          .send(change === "another key" ? { credentialRefs: swap(row.credentialRefs), credentialSecretRefs: swap(row.credentialSecretRefs) } : { name: `Renamed ${randomUUID()}` });
        expect(edited.status, JSON.stringify(edited.body?.error ?? null)).toBe(200);
        expect(gap.between).toBeNull();
        const checked = await healthCheck(at, toolAccessApp(db));
        expect(checked.status, JSON.stringify(checked.body?.error ?? null)).toBe(200);
        expect(provider.received().at(-1)!.authorization).toBe(`Bearer ${provider.refreshedToken}`);
        expect(provider.refreshes()).toBe(1);
      } finally {
        await provider.close();
      }
    }, 60_000);
  });

  // The same for the writers that have a way of their own to the lists.
  describe("62: a key that is replaced while another writer of a connection's credentials is under way", () => {
    const EXTRA_HEADER = "x-extra-key";
    // Whether a secret holds this value now. A sign-in's token is read by nobody but its connection.
    const holds = async (secretId: string | undefined, value: string) => {
      if (!secretId) return false;
      const [current] = await db.select({ hash: companySecretVersions.valueSha256 }).from(companySecretVersions)
        .where(and(eq(companySecretVersions.secretId, secretId), eq(companySecretVersions.status, "current")));
      return current?.hash === createHash("sha256").update(value).digest("hex");
    };
    const at = (refs: Array<{ configPath: string; secretId: string }>, path = EXTRA_HEADER_PATH) => refs.find((ref) => ref.configPath === path)?.secretId;
    const withExtra = (row: Awaited<ReturnType<typeof connectionRow>>, secretId: string, key = EXTRA_HEADER) => ({
      credentialRefs: [...row.credentialRefs.filter((ref) => ref.name !== EXTRA_HEADER_PATH), headerRef(secretId, EXTRA_HEADER_PATH, key, null)],
      credentialSecretRefs: [...row.credentialSecretRefs.filter((ref) => ref.configPath !== EXTRA_HEADER_PATH), secretRef(secretId, EXTRA_HEADER_PATH)],
    });

    it.each(["an edit", "a reconnect"] as const)("(%s) while somebody signs in to a managed app again, the connection and its shared grant keep the new key and the new sign-in", async (write) => {
      const company = await companyWithManager();
      // The service that holds this app's client and hands over the tokens, and the app's own server.
      const claimed = (accessToken: string) => ({
        v: 1 as const, accessToken, refreshToken: synthetic(), tokenType: "Bearer", accessTokenExpiresAt: new Date(Date.now() + 86_400_000).toISOString(), refreshTokenExpiresAt: null,
        scopes: ["default"], subject: BOARD_USER, companyId: company.id, instanceId: "synthetic", environment: "staging" as const, provider: "asana" as const, profile: "asana.mcp" as const,
      });
      let onClaim = async () => synthetic();
      const connector = {
        getCapabilities: async () => ["asana.mcp"], claim: async () => claimed(await onClaim()), refresh: async () => claimed(synthetic()), revoke: async () => ({}),
        startAuthorization: async ({ returnState }: { returnState: string }) => ({ authorizationUrl: `https://app.asana.com/authorize?state=${encodeURIComponent(returnState)}`, expiresAt: new Date(Date.now() + 600_000).toISOString() }),
      };
      const remote = await startRecordingMcpServer();
      const options = {
        paperclipCloudConnector: connector as never, remoteHttpEndpointLookup: async () => [{ address: "203.0.113.7", family: 4 as const }],
        remoteHttpRequest: (_url: string, init: RequestInit) => fetch(remote.url, init),
      };
      const app = boardApp(toolAccessRoutes(db, options)), service = toolAccessService(db, options);
      const actor = { actorType: "user" as const, actorId: BOARD_USER };
      const signIn = async (connectionId: string) => {
        const started = await service.startOAuth(company.id, connectionId, { redirectUri: "https://paperclip.example/api/tools/oauth/cloud-connector/callback", actor });
        await service.completePaperclipCloudConnectorCallback({ state: new URL(started.authorizationUrl).searchParams.get("state")!, claimId: "synthetic-claim", actor });
      };
      try {
        const { connectionId } = await service.connectGalleryApp(company.id, { galleryKey: "asana", connectionMethodKey: "managed", grantKind: "user", name: `Managed ${randomUUID()}` }, actor);
        await service.updateConnection(connectionId, { credentialPolicy: "shared" });
        await signIn(connectionId);
        const send = async (body: Record<string, unknown>) => {
          const answer = await request(app).patch(`/api/tool-connections/${connectionId}`).send(body);
          expect(answer.status, JSON.stringify(answer.body?.error ?? null)).toBe(200);
        };
        const first = await createSecretThroughRoute(db, company.id, synthetic()), entered = synthetic();
        await send(withExtra(await connectionRow(db, connectionId), first.id));
        const second = await createSecretThroughRoute(db, company.id, entered);
        const token = synthetic();
        let written: PromiseLike<unknown> = Promise.resolve();
        onClaim = async () => {
          if (write === "an edit") await send(withExtra(await connectionRow(db, connectionId), second.id));
          else {
            const answer = Promise.resolve(request(app).post(`/api/tool-connections/${connectionId}/reconnect`).send({ credentialValues: { [EXTRA_HEADER_PATH]: entered } }));
            written = answer;
            while (!await holds(at((await connectionRow(db, connectionId)).credentialSecretRefs), entered)) await new Promise((resolve) => setImmediate(resolve));
          }
          return token;
        };
        await signIn(connectionId);
        await written;
        const row = await connectionRow(db, connectionId), grant = await defaultOrganizationGrant(db, connectionId);
        for (const refs of [row.credentialSecretRefs, grant.credentialSecretRefs]) {
          expect({ key: await holds(at(refs), entered), token: await holds(at(refs, TOKEN_PATH), token) }).toEqual({ key: true, token: true });
        }
        expect(row.credentialRefs.find((ref) => ref.name === EXTRA_HEADER_PATH)?.secretId).toBe(at(row.credentialSecretRefs));
      } finally {
        await remote.close();
      }
    });

    it("wherever in the sharing of a personal sign-in its renewal lands, the company gets the renewed sign-in, or the sharing says to try again", async () => {
      const company = await companyWithManager();
      const answers = new Set<number>();
      for (let reads = 0, landed = true; landed && reads < 40; reads += 1) {
        const provider = await startOAuthMcpServer();
        try {
          const app = toolAccessApp(db);
          const connected = await request(app).post(`/api/companies/${company.id}/tools/apps/connect`).send({ link: `${provider.origin}/mcp`, name: `Shared ${randomUUID()}`, grantKind: "user" });
          expect(connected.status, JSON.stringify(connected.body?.error ?? null)).toBe(201);
          const id = connected.body.connectionId as string;
          const signedIn = await request(app).get("/api/tools/oauth/callback").query({ state: new URL(connected.body.auth.startUrl).searchParams.get("state"), code: "synthetic-code", iss: provider.origin });
          expect(signedIn.status, JSON.stringify(signedIn.body?.error ?? null)).toBe(200);
          await db.update(connectionGrants).set({ providerTenant: sql`jsonb_set(provider_tenant, '{oauth,accessTokenExpiresAt}', ${JSON.stringify(new Date(0).toISOString())}::jsonb)` }).where(eq(connectionGrants.connectionId, id));
          const share = (on: express.Express) => request(on).post(`/api/companies/${company.id}/tools/apps/${id}/finalize-oauth-access`).send({ grantKind: "organization" });
          let done = false;
          const gap: Gap = { reader: "edit", copied: false, reads, between: async () => {
            done = (await connectionRow(db, id)).credentialPolicy === "shared";
            if (!done) expect((await request(app).post(`/api/tool-connections/${id}/health-check`).send({})).status).toBe(200);
          } };
          const shared = await share(toolAccessApp(readingAcross(db, gap)));
          landed = gap.between === null && !done;
          if (!landed) break;
          answers.add(shared.status);
          if (shared.status !== 200) {
            expect({ status: shared.status, code: shared.body.details?.code ?? shared.body.code }).toEqual({ status: 409, code: "connected_identity_changed" });
            expect((await share(app)).status).toBe(200);
          }
          for (const refs of [(await connectionRow(db, id)).credentialSecretRefs, (await defaultOrganizationGrant(db, id)).credentialSecretRefs]) {
            expect({ moment: reads, renewed: await holds(at(refs, TOKEN_PATH), provider.refreshedToken) }).toEqual({ moment: reads, renewed: true });
          }
        } finally {
          await provider.close();
        }
      }
      expect([...answers].sort()).toEqual([200, 409]);
    }, 240_000);

    it.each(["another header for the key", "another key"] as const)("(%s) an edit while a machine sign-in is tested is stored, and the test keeps it or says that the connection changed", async (change) => {
      const company = await companyWithManager();
      const secrets = { first: synthetic() };
      const provider = await startMachineSignInServer(secrets);
      try {
        const app = toolAccessApp(db);
        const created = await request(app).post(`/api/companies/${company.id}/tools/machine-sign-in`).send({
          link: provider.url, name: `Machine ${randomUUID()}`, authorizationServer: provider.origin, method: "client_secret", clientId: "synthetic-client", clientSecret: secrets.first,
        });
        expect(created.status, JSON.stringify(created.body?.error ?? null)).toBe(201);
        const id = created.body.connectionId as string;
        const test = (on: express.Express) => request(on).post(`/api/tool-connections/${id}/machine-sign-in/test`).send({});
        expect((await test(app)).status).toBe(200);
        const first = await createSecretThroughRoute(db, company.id, synthetic()), second = await createSecretThroughRoute(db, company.id, synthetic());
        expect((await patchConnection(db, id, withExtra(await connectionRow(db, id), first.id))).status).toBe(200);
        const [key, secretId] = change === "another key" ? [EXTRA_HEADER, second.id] : ["x-renamed-key", first.id];
        const gap: Gap = { reader: "edit", copied: false, between: async () => {
          expect((await patchConnection(db, id, withExtra(await connectionRow(db, id), secretId, key))).status).toBe(200);
        } };
        const tested = await test(toolAccessApp(readingAcross(db, gap)));
        expect(gap.between).toBeNull();
        expect(tested.status).toBe(change === "another key" ? 409 : 200);
        const row = await connectionRow(db, id), grant = await defaultOrganizationGrant(db, id);
        const header = row.credentialRefs.find((ref) => ref.name === EXTRA_HEADER_PATH);
        expect({ key: header?.key, header: header?.secretId, secret: at(row.credentialSecretRefs), grant: at(grant.credentialSecretRefs) })
          .toEqual({ key, header: secretId, secret: secretId, grant: secretId });
      } finally {
        await provider.close();
      }
    });

    it("a key that is replaced just before somebody leaves the company stays replaced", async () => {
      const company = await createCompany(db);
      const [member] = await db.insert(companyMemberships).values({
        companyId: company.id, principalType: "user", principalId: BOARD_USER, status: "active", membershipRole: "operator",
      }).returning();
      const own = await createPersonalSecret(db, company.id, synthetic());
      const first = await createSecretThroughRoute(db, company.id, synthetic()), second = await createSecretThroughRoute(db, company.id, synthetic());
      // A row from before keys were kept apart: the connection's own list names the person's key beside the company's.
      const connection = await createConnectionThroughRoute(db, company.id, { config: { url: "http://127.0.0.1:9/" }, credentialPolicy: "per_user", ...namingInBothLists(first.id) });
      const personal = secretRef(own.id, "headers.x-personal-key");
      await db.update(toolConnections).set({ credentialSecretRefs: [secretRef(first.id), personal] }).where(eq(toolConnections.id, connection.id));
      await db.insert(connectionGrants).values({ companyId: company.id, connectionId: connection.id, kind: "user", subjectUserId: BOARD_USER, status: "active", isDefault: false, credentialSecretRefs: [personal] });
      const members = express();
      members.use(express.json(), (req, _res, next) => {
        req.actor = { type: "board", userId: "another-admin", userName: "Another admin", userEmail: null, isInstanceAdmin: true, source: "local_implicit" };
        next();
      });
      members.use("/api", accessRoutes(db, { deploymentMode: "local_trusted", deploymentExposure: "private", bindHost: "127.0.0.1", allowedHostnames: [] }), errorHandler);
      const [edited, left] = await inLockOrder<{ status: number; body: any }>(connection.id, [
        () => patchConnection(db, connection.id, { credentialRefs: [headerRef(second.id)], credentialSecretRefs: [secretRef(second.id), personal] }),
        () => request(members).post(`/api/companies/${company.id}/members/${member!.id}/archive`).send({}),
      ]);
      expect([edited!.status, left!.status], JSON.stringify([edited!.body?.error, left!.body?.error])).toEqual([200, 200]);
      const row = await connectionRow(db, connection.id);
      expect({ headers: row.credentialRefs.map((ref) => ref.secretId), secrets: row.credentialSecretRefs.map((ref) => ref.secretId) }).toEqual({ headers: [second.id], secrets: [second.id] });
    });

    it("a key that is replaced while a server start moves an old sign-in's tokens to the vault stays replaced", async () => {
      const company = await companyWithManager();
      const first = await createSecretThroughRoute(db, company.id, synthetic()), second = await createSecretThroughRoute(db, company.id, synthetic());
      const connection = await createConnectionThroughRoute(db, company.id, { config: { url: "http://127.0.0.1:9/" }, ...namingInBothLists(first.id) });
      const config = { url: "http://127.0.0.1:9/", oauth: { access_token: synthetic() } };
      await db.update(toolConnections).set({ config, transportConfig: config }).where(eq(toolConnections.id, connection.id));
      const gap: Gap = { reader: "edit", copied: false, between: async () => { expect((await patchConnection(db, connection.id, namingInBothLists(second.id))).status).toBe(200); } };
      await backfillLegacyToolOAuthTokens(readingAcross(db, gap));
      expect(gap.between).toBeNull();
      const row = await connectionRow(db, connection.id);
      expect({ header: row.credentialRefs.find((ref) => ref.name === HEADER_PATH)?.secretId, secret: at(row.credentialSecretRefs, HEADER_PATH) }).toEqual({ header: second.id, secret: second.id });
      expect(at(row.credentialSecretRefs, TOKEN_PATH)).toBeTruthy();
      expect(row.config.oauth).toEqual({});
    });

    it("wherever in a cancelled first sign-in a key is saved, none of the connection's keys stays", async () => {
      const company = await companyWithManager();
      const provider = await startOAuthMcpServer();
      try {
        for (let reads = 0, landed = true; landed && reads < 40; reads += 1) {
          const connected = await request(toolAccessApp(db)).post(`/api/companies/${company.id}/tools/apps/connect`).send({ link: `${provider.origin}/mcp`, name: `Cancelled ${randomUUID()}`, grantKind: "organization" });
          expect(connected.status, JSON.stringify(connected.body?.error ?? null)).toBe(201);
          const id = connected.body.connectionId as string;
          const gap: Gap = { reader: "edit", copied: false, reads, between: async () => { await reconnectRequest(db, id, { [HEADER_PATH]: synthetic() }); } };
          const cancelled = await request(toolAccessApp(readingAcross(db, gap))).post(`/api/tool-connections/${id}/sign-in/cancel`).send({});
          expect(cancelled.status, JSON.stringify(cancelled.body?.error ?? null)).toBe(200);
          landed = gap.between === null;
          expect({ moment: reads, status: (await connectionRow(db, id)).status, keys: await ownKeysLeft(company.id) }).toEqual({ moment: reads, status: "archived", keys: [] });
        }
      } finally {
        await provider.close();
      }
    }, 240_000);
  });

  // Remove looks who uses the app's keys and then deletes them. Somebody else can
  // save one of them for another app at the same address in between. Is he told that it's saved, it stays.
  describe("69: a key that another app takes up while its own app is removed", () => {
    it.each(["the key it has", "a key that an edit replaced"] as const)("(%s) wherever in Remove that lands, an accepted edit keeps the key, and the other app's check sends it", async (which) => {
      const company = await companyWithManager();
      const remote = await startRecordingMcpServer();
      try {
        const accepted: number[] = [];
        let moments = 0;
        for (let reads = 0, landed = true; landed && reads < 40; reads += 1) {
          const connection = await connectionWithOwnKey(company.id, remote.url, "shared");
          const taken = connection.secretId;
          if (which === "a key that an edit replaced") {
            const made = await createSecretThroughRoute(db, company.id, synthetic());
            expect((await patchConnection(db, connection.id, namingInBothLists(made.id))).status).toBe(200);
          }
          const other = await createConnectionThroughRoute(db, company.id, { config: { url: remote.url } });
          let answer = 0;
          const gap: Gap = { reader: "edit", copied: false, reads, between: async () => { answer = (await patchConnection(db, other.id, namingInBothLists(taken))).status; } };
          const removed = await request(toolAccessApp(readingAcross(db, gap))).delete(`/api/tool-connections/${connection.id}`);
          expect({ moment: reads, removed: removed.status }).toEqual({ moment: reads, removed: 200 });
          landed = gap.between === null;
          if (!landed) break;
          moments += 1;
          expect(answer, `moment ${reads}`).toBeLessThan(500);
          if (answer !== 200) continue;
          accepted.push(reads);
          await expectSecretKept(company.id, taken, connection.key);
          await expectHealthSendsWith(other.id, remote, { authorization: connection.key });
        }
        expect(moments).toBeGreaterThan(5);
        expect(accepted.length).toBeGreaterThan(5);
      } finally {
        await remote.close();
      }
    }, 240_000);
  });
});
