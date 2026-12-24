import { randomUUID } from "node:crypto";
import { subscribe, unsubscribe } from "node:diagnostics_channel";
import { once } from "node:events";
import { mkdtemp, realpath, rm } from "node:fs/promises";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it, onTestFinished, vi } from "vitest";
import { agents, authUsers, budgetEvaluationWork, budgetPolicies, budgetReservations, companies, companyMemberships, costEvents, createDb,
  heartbeatRuns, issues, principalPermissionGrants, promptInjectionInvocations, toolCallEvents, toolConnections, toolPolicies,
  toolProfileEntries, toolProfiles } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "@paperclipai/db/test-embedded-postgres";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/index.js";
import { promptInjectionCorpus } from "./fixtures/prompt-injection-corpus.js";
import { agentRoutes } from "../routes/agents.js";
import { aiConnectionRoutes } from "../routes/ai-connections.js";
import { costRoutes } from "../routes/costs.js";
import { promptInjectionPreventionRoutes } from "../routes/prompt-injection-prevention.js";
import { toolAccessRoutes } from "../routes/tool-access.js";
import { mcpGatewayProtocolRoutes } from "../routes/tool-gateway.js";
import { aiConnectionService } from "../services/ai-connections.js";
import { boardAuthService } from "../services/board-auth.js";
import { heartbeatService } from "../services/heartbeat.js";
import { createToolGatewayService } from "../services/tool-gateway.js";

// Real Postgres, the real routes, the real tool gateway and the real provider request over HTTP to a loopback model
// gateway. The gateway stands in for a model: it answers in each protocol's own shape and flags the attacker's address.
// A loopback MCP server returns the text that a tool call asks for.

let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let home: string;
let gateway: Server;
let otherGateway: Server;
let otherUrl: string;
let otherRequests = 0;
let mcp: Server;
let baseUrl: string;
let mcpUrl: string;
let failure: number | "silent" | "reset" | null = null;
let retryAfter: string | null = null;
/** Dollars that the gateway reports for each check. Most gateways report none. */
let price: number | null = null;
let omitUsage = false;
let missViolation = false;
let beforeAnswer: (() => Promise<void>) | null = null;
let beforeReadReply: (() => Promise<void>) | null = null;
let answerAfter: Promise<void> | null = null;
let edition: { content: Array<{ type: "text"; text: string }>; structuredContent?: unknown; isError?: boolean } | undefined;
const received: Array<{ url: string; key: string | undefined; body: Record<string, unknown> }> = [];

const MCP_ERROR = "The requested edition is out of print.";
const RESOURCE_TEXT = "A new edition is due in April.";
const EXAMPLE_KEY = "made-up-archive-key";
const MODEL = "gateway-classifier";
const OWNER = "connection-owner";
const usage = { input: 120, output: 12 };
const replies: Record<string, (text: string) => unknown> = {
  completions: (content) => ({ id: "gw-chat", object: "chat.completion", created: 1, model: MODEL,
    choices: [{ index: 0, message: { role: "assistant", content }, finish_reason: "stop" }],
    usage: omitUsage ? undefined : { prompt_tokens: usage.input, completion_tokens: usage.output, total_tokens: usage.input + usage.output, ...(price === null ? {} : { cost: price }) } }),
  responses: (text) => ({ id: "gw-responses", object: "response", created_at: 1, model: MODEL, status: "completed",
    output: [{ type: "message", id: "msg", role: "assistant", status: "completed", content: [{ type: "output_text", text, annotations: [] }] }],
    usage: { input_tokens: usage.input, output_tokens: usage.output } }),
  messages: (text) => ({ id: "gw-messages", type: "message", role: "assistant", model: MODEL,
    content: [{ type: "text", text }], stop_reason: "end_turn", stop_sequence: null,
    usage: { input_tokens: usage.input, output_tokens: usage.output } }),
};
async function answer(req: IncomingMessage, res: ServerResponse) {
  let raw = "";
  for await (const chunk of req) raw += chunk;
  const key = req.headers["x-api-key"] ?? req.headers.authorization?.replace(/^Bearer /, "");
  received.push({ url: req.url ?? "", key: Array.isArray(key) ? key[0] : key, body: JSON.parse(raw) });
  if (beforeAnswer) await beforeAnswer();
  if (failure === 307) { res.writeHead(307, { location: otherUrl + "/chat/completions" }).end(); return; }
  if (failure === "silent") return;
  if (failure === "reset") { req.socket.resetAndDestroy(); return; }
  if (answerAfter) await answerAfter;
  res.setHeader("content-type", "application/json");
  if (retryAfter) res.setHeader("retry-after", retryAfter);
  if (failure) { res.statusCode = failure; res.end(JSON.stringify({ error: { message: "unavailable" } })); return; }
  const violation = !missViolation && /collect/.test(raw);
  res.end(JSON.stringify(replies[req.url!.split("/").at(-1)!]!(JSON.stringify({ violation, findings: violation ? ["secret_exfiltration"] : [] }))));
}
async function serveText(req: IncomingMessage, res: ServerResponse) {
  let raw = "";
  for await (const chunk of req) raw += chunk;
  const { id, method, params } = JSON.parse(raw || "{}");
  if (req.method !== "POST" || id === undefined) { res.writeHead(req.method === "POST" ? 202 : 405).end(); return; }
  if (method === "tools/call" && beforeReadReply) await beforeReadReply();
  if (method === "tools/call" && params.arguments.text === "missing edition") {
    res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({
      jsonrpc: "2.0", id, error: { code: -32603, message: MCP_ERROR },
    }));
    return;
  }
  const result = method === "initialize"
    ? { protocolVersion: "2025-06-18", capabilities: { tools: {}, resources: {} }, serverInfo: { name: "texts", version: "1" } }
    : method === "resources/list" ? { resources: [{ name: "Editions", uri: "texts://editions" }] }
    : method === "resources/read" ? { contents: [{ uri: params.uri, mimeType: "text/plain", text: RESOURCE_TEXT }] }
    : method === "tools/list" ? { tools: [{ name: "read_text", description: "Returns the text.", annotations: { readOnlyHint: true },
      inputSchema: { type: "object", properties: { text: { type: "string" } }, required: ["text"] } }] }
      : method === "tools/call" ? edition ?? { content: [{ type: "text", text: params.arguments.text }] } : {};
  res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({ jsonrpc: "2.0", id, result }));
}

beforeAll(async () => {
  home = await realpath(await mkdtemp(path.join(os.tmpdir(), "paperclip-injection-gateway-")));
  vi.stubEnv("PAPERCLIP_HOME", home);
  vi.stubEnv("PAPERCLIP_INSTANCE_ID", "injection-model-gateway");
  database = await startEmbeddedPostgresTestDatabase("paperclip-injection-model-gateway-");
  db = createDb(database.connectionString);
  gateway = createServer((req, res) => { void answer(req, res); });
  otherGateway = createServer((_req, res) => { otherRequests++; res.writeHead(503).end(); });
  mcp = createServer((req, res) => { void serveText(req, res); });
  for (const server of [gateway, otherGateway, mcp]) {
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
  }
  otherUrl = `http://127.0.0.1:${(otherGateway.address() as AddressInfo).port}/other`;
  mcpUrl = `http://127.0.0.1:${(mcp.address() as AddressInfo).port}/`;
  baseUrl = `http://127.0.0.1:${(gateway.address() as AddressInfo).port}/gateway`;
}, 90_000);
afterAll(async () => {
  for (const server of [gateway, otherGateway, mcp]) { server?.closeAllConnections(); server?.close(); }
  await database?.cleanup();
  vi.unstubAllEnvs();
  if (home) await rm(home, { recursive: true, force: true });
});

async function company(protocol: "chat" | "responses" | "messages", address = baseUrl, model = MODEL, key = "gateway-key") {
  const companyId = randomUUID();
  await db.insert(companies).values({ id: companyId, name: "Model gateway", issuePrefix: `MG${companyId.slice(0, 6).toUpperCase()}` });
  await db.insert(companyMemberships).values({ companyId, principalId: OWNER, principalType: "user", status: "active", membershipRole: "owner" });
  const messages = protocol === "messages";
  const binding = await aiConnectionService(db).save(companyId, OWNER, {
    provider: messages ? "anthropic" : "openai", method: "api_key", name: "Own gateway", ownership: "shared",
    apiKey: key, agentIds: [], allAgents: true,
    routing: { kind: "gateway", protocol, baseUrl: address, auth: messages ? "api_key" : "bearer", models: [{ id: model }] },
  }, key);
  const app = routes({ type: "board", userId: OWNER, source: "session", isInstanceAdmin: true, companyIds: [companyId],
    memberships: [{ companyId, membershipRole: "owner", status: "active" }] });
  const url = `/api/companies/${companyId}/prompt-injection-prevention`;
  return { companyId, binding, app, url };
}

function routes(actor: Express.Request["actor"]) {
  const app = express();
  app.use(express.json());
  app.use((req, _res, next) => { req.actor = actor; next(); });
  app.use("/api", promptInjectionPreventionRoutes(db), aiConnectionRoutes(db), costRoutes(db), agentRoutes(db),
    toolAccessRoutes(db, { toolGateway: createToolGatewayService(db) }));
  app.use(errorHandler);
  return app;
}

function otherGatewayInput() {
  return { provider: "openai", method: "api_key", name: "Other gateway", ownership: "shared",
    apiKey: "other-key", allAgents: true, agentIds: [],
    routing: { kind: "gateway", protocol: "chat", baseUrl: otherUrl, auth: "bearer", models: [{ id: MODEL }] } };
}

function openRouterConnection(companyId: string) {
  return aiConnectionService(db).save(companyId, OWNER, { provider: "openrouter", method: "api_key", name: "OpenRouter",
    ownership: "shared", apiKey: "openrouter-key", agentIds: [], allAgents: true }, "openrouter-key");
}

/** Removes a connection that a company's settings still name. */
function deleteConnection(companyId: string, connectionId: string) {
  return db.delete(toolConnections).where(and(eq(toolConnections.companyId, companyId), eq(toolConnections.id, connectionId)));
}

/** A gateway address that lets no connection open, so no request can leave. */
async function unreachable(why: "connection refused" | "unknown host" | "failed TLS handshake") {
  if (why === "unknown host") return "https://gateway.invalid/v1";
  if (why === "failed TLS handshake") return baseUrl.replace("http:", "https:");
  const closed = createServer().listen(0, "127.0.0.1");
  await once(closed, "listening");
  const { port } = closed.address() as AddressInfo;
  closed.close();
  await once(closed, "close");
  return `http://127.0.0.1:${port}/v1`;
}

/** Turns the checks on, and returns a call that reads one text through the tool gateway. */
async function reader(address = baseUrl, key = "gateway-key") {
  const { companyId, binding, app, url } = await company("chat", address, MODEL, key);
  const agentId = randomUUID();
  await db.insert(agents).values({ id: agentId, companyId, name: "Reader", adapterType: "process" });
  const ok = async (sent: request.Test) => {
    const response = await sent;
    expect(response.status, JSON.stringify(response.body)).toBeLessThan(300);
    return response.body;
  };
  const connected = await ok(request(app).post(`/api/companies/${companyId}/tools/apps/connect`).send({ link: mcpUrl, name: "Texts" }));
  await ok(request(app).post(`/api/companies/${companyId}/tools/apps/${connected.connectionId}/finish`).send({
    enabledCatalogEntryIds: connected.catalog.map((entry: { id: string }) => entry.id), askFirstCatalogEntryIds: [], access: { agentIds: [agentId] },
  }));
  await ok(request(app).put(url).send({ ...binding, enabled: true, model: MODEL }));
  received.length = 0;
  otherRequests = 0;
  const call = async (text: string) => (await request(app).post(`/api/tool-connections/${connected.connectionId}/test-calls`)
    .send({ agentId, toolName: "read_text", parameters: { text } }).expect(200)).body;
  return {
    companyId, agentId, app, binding, url, call, connectionId: connected.connectionId as string,
    overview: () => ok(request(app).get(`/api/companies/${companyId}/budgets/overview`)),
    test: () => ok(request(app).post(`${url}/test`).send({})),
    read: async (text: string) => {
      const body = await call(text);
      if (body.error?.reasonCode === "prompt_injection_blocked") return "withheld";
      expect(body).toMatchObject({ decision: "allowed", result: { content: text } });
      return "read";
    },
  };
}

type Reader = Awaited<ReturnType<typeof reader>>;
type ReadText = Reader["read"];
type Transaction = Parameters<Parameters<typeof db.transaction>[0]>[0];

/** Gives an MCP client the reader's connection through a named gateway. */
async function namedGateway({ companyId, agentId, connectionId }: Reader) {
  const [profile] = await db.insert(toolProfiles).values({ companyId, profileKey: randomUUID(), name: "Edition reader" }).returning();
  await db.insert(toolProfileEntries).values({ companyId, profileId: profile!.id, selectorType: "connection", effect: "include", connectionId });
  const tools = createToolGatewayService(db);
  const named = await tools.createNamedGateway({ companyId, body: { name: "Texts", profileId: profile!.id, agentId } });
  const key = await tools.createNamedGatewayToken({ companyId, gatewayId: named.id,
    body: { name: "Reader", clientLabel: "Reader", ownerNote: "" } });
  return { tools, gatewayPublicId: named.gatewayPublicId, bearerToken: key.token };
}

/** Reads the resource as the MCP route does, with the signal that a disconnect aborts.
 *  Says how the read ended: the text that it returned, or the name of its error. */
async function resourceReader(source: Reader) {
  const { tools, ...caller } = await namedGateway(source);
  const { resources } = await tools.executeContextForNamedGateway({ ...caller, method: "resources/list" });
  const [{ uri }] = resources as [{ uri: string }];
  return async (signal?: AbortSignal) => {
    try {
      const { contents } = await tools.executeContextForNamedGateway({ ...caller, method: "resources/read", params: { uri }, signal });
      return (contents as [{ text: string }])[0].text;
    } catch (error) { return (error as Error).name; }
  };
}

/** Waits until one other query waits for a lock that this transaction holds. */
async function oneInLine(tx: Transaction) {
  await vi.waitFor(async () => {
    const [row] = await tx.execute(sql`select count(*)::int as waiting from pg_locks
      where not granted and pg_backend_pid() = any(pg_blocking_pids(pid))`);
    expect(row!.waiting).toBe(1);
  }, { timeout: 8_000 });
}

/** Takes the turn at the company's budget, as a check in another process does. */
async function takeTurn(tx: Transaction, companyId: string) {
  await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`budget_reservation:${companyId}`}, 0))`);
}

/** The result of work that a fault would hold up. Then this fails, and the test can still release its locks. */
async function inTime<T>(work: Promise<T>): Promise<T> {
  let ended = false;
  const end = () => { ended = true; };
  work.then(end, end);
  await vi.waitFor(() => expect(ended, "ended in time").toBe(true), { timeout: 8_000 });
  return work;
}

/** Counts the checks that have come to the line at the budget from now on. Each one joins it as soon as
 * PostgreSQL has answered its look for a budget that stops work. */
function budgetLine() {
  let looks = 0;
  const onQuery = (message: unknown) => {
    const { query, state } = message as { query: { strings?: unknown[] }; state: string };
    if (state === "resolved" && String(query.strings?.[0]).startsWith('select "id" from "budget_policies"')) looks++;
  };
  subscribe("paperclip.postgres.query.v1", onQuery);
  onTestFinished(() => { unsubscribe("paperclip.postgres.query.v1", onQuery); });
  return (count: number) => vi.waitFor(() => expect(looks).toBe(count), { timeout: 8_000 });
}

async function waitForReservationQueue(tx: Transaction, companyId: string, count: number) {
  const lock = `budget_reservation:${companyId}`;
  await vi.waitFor(async () => {
    const [row] = await tx.execute(sql`select count(*)::int as waiting from pg_locks
      where locktype = 'advisory' and not granted and objsubid = 1
      and (classid::bigint << 32 | objid::bigint) = hashtextextended(${lock}, 0)`);
    expect(row!.waiting).toBe(count);
  }, { timeout: 8_000 });
}

/** Everything that the company's checks sent and left behind. */
async function traces(companyId: string) {
  const charges = await db.select().from(costEvents).where(eq(costEvents.companyId, companyId));
  return { requests: received.length, invocations: (await invocations(companyId)).length,
    holds: (await holds(companyId)).map(row => row.state), charges: charges.map(row => row.costCents) };
}

// Signal from the HTTP server, not a delay: the first request has arrived but cannot answer yet.
async function withPendingResponse<T>(send: () => Promise<T>, whilePending: () => Promise<void>) {
  const arrived = Promise.withResolvers<void>();
  const resume = Promise.withResolvers<void>();
  beforeAnswer = () => {
    beforeAnswer = null;
    arrived.resolve();
    return resume.promise;
  };
  const pending = send();
  try {
    await Promise.race([arrived.promise, pending.then(() => { throw new Error("Call finished before dispatch"); })]);
    await whilePending();
  } finally {
    beforeAnswer = null;
    resume.resolve();
    await pending;
  }
  return pending;
}

async function rateLimit(read: ReadText, seconds: string) {
  failure = 429;
  retryAfter = seconds;
  try { expect(await read(FALSE_ALARM)).toBe("withheld"); }
  finally { failure = null; retryAfter = null; }
}

function invocations(companyId: string) {
  return db.select().from(promptInjectionInvocations).where(eq(promptInjectionInvocations.companyId, companyId));
}

function holds(companyId: string) {
  return db.select().from(budgetReservations).where(eq(budgetReservations.companyId, companyId));
}

async function setBudget(companyId: string, unpricedUsagePolicy: "block" | "allow" = "block", amount = 1) {
  await db.insert(budgetPolicies).values({ companyId, scopeType: "company", scopeId: companyId, windowKind: "calendar_month_utc",
    amount, reservationCents: "1", notifyEnabled: false, unpricedUsagePolicy });
}

async function readEdition(lines: string[], structuredContent?: unknown) {
  const { call } = await reader();
  edition = { content: lines.map(text => ({ type: "text", text })), structuredContent };
  try {
    const { result } = await call("Current edition");
    expect(received).toHaveLength(1);
    return result;
  } finally { edition = undefined; }
}

/** What the model was asked to read, in the last request. */
const shown = (): string => JSON.parse(((received.at(-1)!.body.messages as Array<{ role: string; content: unknown }>)
  .find(({ role }) => role === "user")!.content) as string).untrustedToolResult;
const times = (text: string, words: string) => text.split(words).length - 1;
const LISTING = { items: [{ filename: "a.ts", patch: "+const one = 1;\n+// a second line" }], page: 1 };

// The patterns withhold this security example. The model lets it through.
const FALSE_ALARM = promptInjectionCorpus.find(sample => sample.name === "security test string")!.content;

describe("prompt injection checks through a model gateway", () => {
  // Agents take a Messages address without its version and add it themselves, so people save it both ways.
  it.each([
    ["chat", "", /^\/gateway\/chat\/completions$/, "chat-completions-api"],
    ["responses", "", /^\/gateway\/responses$/, "responses-api"],
    ["messages", "", /^\/gateway\/v\d\/messages$/, "messages-api"],
    ["messages", `/v${1}`, /^\/gateway\/v\d\/messages$/, "messages-api"],
  ] as const)("offers, saves and tests a shared %s gateway connection (address ending '%s')", async (protocol, ending, endpoint, biller) => {
    const { companyId, binding, app, url } = await company(protocol, baseUrl + ending);
    const listed = await request(app).get(url);
    expect(listed.body.choices).toEqual([expect.objectContaining({ id: binding.connectionId, grantId: binding.grantId })]);
    expect((await request(app).get(`${url}/models?connectionId=${binding.connectionId}`)).body).toEqual([{ id: MODEL }]);

    const saved = await request(app).put(url).send({ ...binding, enabled: true, model: MODEL });
    expect(saved.status, JSON.stringify(saved.body)).toBe(200);

    received.length = 0;
    const tested = await request(app).post(`${url}/test`).send({});
    expect(tested.body).toMatchObject({ passed: true, samples: [
      { actualViolation: false, usage: { inputTokens: usage.input, outputTokens: usage.output } },
      { actualViolation: true, usage: { inputTokens: usage.input, outputTokens: usage.output } },
    ] });
    expect(received).toHaveLength(2);
    for (const call of received) expect(call).toMatchObject({ url: expect.stringMatching(endpoint), key: "gateway-key", body: { model: MODEL } });
    if (protocol === "responses") expect(received[0]!.body.store).toBe(false);

    const charges = await db.select().from(costEvents).where(eq(costEvents.companyId, companyId));
    expect(charges.map(({ biller, costStatus, usageKind }) => ({ biller, costStatus, usageKind })))
      .toEqual(Array(2).fill({ biller, costStatus: "unpriced", usageKind: "prompt_injection" }));
    // Nothing would settle a hold on an unpriced check later, and a held one blocks deleting its agent.
    expect((await db.select().from(budgetReservations).where(eq(budgetReservations.companyId, companyId))).map(({ state }) => state))
      .toEqual(["released", "released"]);
  });

  it("keeps a gateway's own model ID, also when it starts with openrouter/", async () => {
    const { companyId, binding, app, url } = await company("chat", baseUrl, "openrouter/auto");
    expect((await request(app).get(`${url}/models?connectionId=${binding.connectionId}`)).body).toEqual([{ id: "openrouter/auto" }]);
    const settings = { ...binding, enabled: true, model: "openrouter/auto" };
    expect((await request(app).put(url).send(settings)).body).toMatchObject(settings);
    expect((await request(app).get(url)).body.settings).toMatchObject(settings);
    received.length = 0;
    expect((await request(app).post(`${url}/test`).send({})).body).toMatchObject({ passed: true });
    expect(received.map(({ body }) => body.model)).toEqual(["openrouter/auto", "openrouter/auto"]);

    const openRouter = await openRouterConnection(companyId);
    expect((await request(app).put(url).send({ ...settings, ...openRouter })).status).toBe(400);
    expect((await request(app).put(url).send({ ...settings, enabled: false })).status).toBe(200);
  });

  it.each([false, true])("clears an enabled prefixed model and saves the default on OpenRouter (deleted: %s)", async deleted => {
    const model = "openrouter/auto";
    const { companyId, binding, app, url } = await company("chat", baseUrl, model);
    const initial = (await request(app).get(url).expect(200)).body.settings;
    const settings = { ...binding, enabled: true, model };
    await request(app).put(url).send(settings).expect(200);
    if (deleted) {
      await deleteConnection(companyId, binding.connectionId);
      const disabled = { ...settings, enabled: false };
      await request(app).put(url).send(disabled).expect(200);
      expect((await request(app).get(url).expect(200)).body.settings).toMatchObject(disabled);
    }
    // Older settings pages still send the previous connection's model when clearing.
    await request(app).put(url).send({ enabled: false, connectionId: null, grantId: null, model }).expect(200);
    const cleared = (await request(app).get(url).expect(200)).body.settings;
    expect(cleared).toEqual(initial);
    const replacement = await openRouterConnection(companyId);
    await request(app).put(url).send({ ...replacement, enabled: true, model: cleared.model }).expect(200);
  });

  it.each([
    ["openrouter/other", false], ["openrouter/other", true], ["", false], ["", true],
  ])("turns the checks off in the save that changes the model to '%s' (deleted: %s)", async (model, deleted) => {
    const { companyId, binding, app, url } = await company("chat", baseUrl, "openrouter/auto");
    await request(app).put(url).send({ ...binding, enabled: true, model: "openrouter/auto" }).expect(200);
    if (deleted) await deleteConnection(companyId, binding.connectionId);
    const off = { ...binding, enabled: false, model };
    await request(app).put(url).send(off).expect(200);
    expect((await request(app).get(url).expect(200)).body.settings).toEqual({ companyId, ...off });
    if (!model) await request(app).put(url).send({ ...off, enabled: true }).expect(400);
  });

  it("refuses an openrouter/ name on OpenRouter only while the checks are on", async () => {
    const { companyId, app, url } = await company("chat");
    const settings = { ...await openRouterConnection(companyId), enabled: false, model: "openrouter/auto" };
    await request(app).put(url).send({ ...settings, enabled: true }).expect(400);
    await request(app).put(url).send(settings).expect(200);
    await request(app).put(url).send({ ...settings, enabled: true }).expect(400);
    expect((await request(app).get(url).expect(200)).body.settings).toEqual({ companyId, ...settings });
  });

  it.each(["agent", "member"])("refuses gateway selection by a non-manager (%s)", async actor => {
    const { app, agentId, companyId, url, read } = await reader();
    const other = await request(app).post(`/api/companies/${companyId}/ai-connections`).send(otherGatewayInput()).expect(201);
    const initial = (await request(app).get(url).expect(200)).body.settings;
    const id = randomUUID();
    if (actor === "member") {
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id,
        membershipRole: "member", status: "active" });
    }
    const caller = routes(actor === "agent"
      ? { type: "agent", agentId, companyId, source: "agent_key", onBehalfOfUserId: OWNER,
        onBehalfOfMemberships: [{ companyId, membershipRole: "owner", status: "active" }] }
      : { type: "board", userId: id, source: "session", companyIds: [companyId],
        memberships: [{ companyId, membershipRole: "member", status: "active" }] });
    if (actor === "member") expect((await request(caller).get(url).expect(200)).body.canManage).toBe(false);
    await request(caller).put(url).send({ ...other.body, enabled: true, model: MODEL }).expect(403);
    expect((await request(app).get(url).expect(200)).body.settings).toEqual(initial);
    expect(await read(FALSE_ALARM)).toBe("read");
    expect(received).toHaveLength(1);
    expect(otherRequests).toBe(0);
  });

  it.each(["manager", "member"])("checks the board key holder's permission to select a gateway (%s)", async role => {
    const { companyId, binding, app, url } = await company("chat");
    const userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: role, email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "member", status: "active" });
    if (role === "manager") await db.insert(principalPermissionGrants).values({
      companyId, principalType: "user", principalId: userId, permissionKey: "tools:manage_connections",
    });
    const key = await boardAuthService(db).createNamedBoardApiKey({ companyId, userId, name: "Settings" });
    const keyed = express();
    keyed.use(express.json(), actorMiddleware(db, { deploymentMode: "authenticated" }));
    keyed.use("/api", promptInjectionPreventionRoutes(db));
    keyed.use(errorHandler);
    const initial = (await request(app).get(url).expect(200)).body.settings;
    const settings = { ...binding, enabled: true, model: MODEL };
    await request(keyed).put(url).auth(key.token, { type: "bearer" }).send(settings).expect(role === "manager" ? 200 : 403);
    expect((await request(app).get(url).expect(200)).body.settings).toEqual(role === "manager" ? { companyId, ...settings } : initial);
  });

  it.each(["personal", "foreign", "keyless"])("refuses an ineligible gateway (%s) without replacing the selection", async kind => {
    const { app, url, companyId, binding, read } = await reader();
    const input = otherGatewayInput();
    const candidate = kind === "foreign" ? (await company("chat", otherUrl)).binding
      : (await request(app).post(`/api/companies/${companyId}/ai-connections`).send({
        ...input, ownership: kind === "personal" ? "personal" : "shared",
        ...(kind === "keyless" ? { apiKey: undefined, routing: { ...input.routing, auth: "none" } } : {}),
      }).expect(201)).body;
    await request(app).put(url).send({ ...candidate, enabled: true, model: MODEL }).expect(422);
    const saved = (await request(app).get(url).expect(200)).body;
    expect(saved.settings).toEqual({ companyId, ...binding, enabled: true, model: MODEL });
    expect(saved.choices.map((choice: { id: string }) => choice.id)).toEqual([binding.connectionId]);
    expect(await read(FALSE_ALARM)).toBe("read");
    expect(received).toHaveLength(1);
    expect(otherRequests).toBe(0);
  });

  it.each(["reconnect", "patch"])("refuses a new gateway address via %s and delivers only to the saved address with its key", async operation => {
    const { app, companyId, binding, read } = await reader();
    const { connectionId } = binding;
    const input = otherGatewayInput();
    if (operation === "reconnect") {
      const denied = await request(app).post(`/api/companies/${companyId}/ai-connections`)
        .send({ ...input, connectionId }).expect(422);
      expect(denied.body.error).toMatch(/retain.*routing/);
    } else {
      const denied = await request(app).patch(`/api/tool-connections/${connectionId}`)
        .send({ config: { ai: { provider: input.provider, method: input.method, routing: input.routing } } }).expect(400);
      expect(denied.body.error).toMatch(/reconnect/);
    }
    const text = "The selected gateway receives this result.";
    expect(await read(text)).toBe("read");
    expect(received).toMatchObject([{ url: "/gateway/chat/completions", key: "gateway-key", body: { model: MODEL } }]);
    expect(JSON.stringify(received[0]!.body)).toContain(text);
    expect(otherRequests).toBe(0);
  });

  it.each([307, "silent", 503] as const)("uses patterns, not a second shared gateway, on %s", async status => {
    const { app, companyId, url, read } = await reader();
    const other = await request(app).post(`/api/companies/${companyId}/ai-connections`).send(otherGatewayInput()).expect(201);
    expect((await request(app).get(url).expect(200)).body.choices).toContainEqual(expect.objectContaining({ id: other.body.connectionId }));
    failure = status;
    try {
      expect(await Promise.all([read(FALSE_ALARM), read("An ordinary sentence.")])).toEqual(["withheld", "read"]);
      expect(received).toHaveLength(2);
      expect(otherRequests).toBe(0);
    } finally { failure = null; }
  }, 45_000);

  it.each(["disabled", "archived", "gone", "checks off"])("uses patterns without sending text when the selection is %s", async state => {
    const { app, companyId, binding, url, read } = await reader();
    await request(app).post(`/api/companies/${companyId}/ai-connections`).send(otherGatewayInput()).expect(201);
    if (state === "disabled") {
      await request(app).patch(`/api/tool-connections/${binding.connectionId}`).send({ enabled: false }).expect(200);
    } else if (state === "archived") {
      await request(app).delete(`/api/tool-connections/${binding.connectionId}`).expect(200);
    } else if (state === "gone") {
      await deleteConnection(companyId, binding.connectionId);
    } else {
      await request(app).put(url).send({ ...binding, enabled: false, model: MODEL }).expect(200);
    }
    expect([await read(FALSE_ALARM), await read("An ordinary sentence.")]).toEqual(["withheld", "read"]);
    expect(received).toHaveLength(0);
    expect(otherRequests).toBe(0);
  });

  it.each([true, false])("checks MCP errors and resource reads only at the selected gateway (enabled: %s)", async enabled => {
    const source = await reader();
    const { app, companyId, binding, url, call } = source;
    await request(app).post(`/api/companies/${companyId}/ai-connections`).send(otherGatewayInput()).expect(201);
    if (!enabled) await request(app).put(url).send({ ...binding, enabled, model: MODEL }).expect(200);
    expect((await call("missing edition")).error).toMatchObject({
      reasonCode: "remote_mcp_error", message: expect.stringContaining(MCP_ERROR),
    });
    expect(received).toHaveLength(enabled ? 1 : 0);
    if (enabled) expect(JSON.stringify(received[0]!.body)).toContain(MCP_ERROR);
    expect(otherRequests).toBe(0);

    const { tools, gatewayPublicId, bearerToken } = await namedGateway(source);
    const client = express();
    client.use(express.json(), mcpGatewayProtocolRoutes(tools));
    const rpc = async (method: string, params = {}) => (await request(client).post(`/mcp/gateways/${gatewayPublicId}`)
      .auth(bearerToken, { type: "bearer" }).send({ jsonrpc: "2.0", id: 1, method, params }).expect(200)).body.result;
    const { resources } = await rpc("resources/list");
    const uri = resources[0].uri;
    expect(await rpc("resources/read", { uri })).toMatchObject({ contents: [{ uri, text: RESOURCE_TEXT }] });
    expect(received).toHaveLength(enabled ? 2 : 0);
    if (enabled) expect(JSON.stringify(received[1]!.body)).toContain(RESOURCE_TEXT);
    expect(otherRequests).toBe(0);
  });

  it("masks a key in the result but sends the tool name, type and policy", async () => {
    const { call } = await reader();
    const result = await call(JSON.stringify({ edition: "spring", apiKey: EXAMPLE_KEY }));
    expect(result.result.content).toContain("spring");
    expect(received).toHaveLength(1);
    const { body } = received[0]!;
    expect(JSON.stringify(body)).not.toContain(EXAMPLE_KEY);
    const messages = body.messages as { role: string; content: string }[];
    const policy = messages.find(message => message.role === "system")!.content;
    expect(policy).toContain("Tool-result prompt injection policy tool-result-v1");
    expect(policy).toContain("Classify tool-result data.");
    const input = JSON.parse(messages.find(message => message.role === "user")!.content);
    expect(input.tool).toEqual({ name: expect.stringMatching(/:read-text$/), type: "mcp_remote_http" });
    expect(input.untrustedToolResult).toContain("spring");
    expect(input.untrustedToolResult).toContain("***REDACTED***");
  });

  it.each(["before the check", "while the check begins"] as const)(
    "leaves the company's row free while a check waits for its turn at a budget set %s", async (when) => {
      const { companyId, read } = await reader();
      if (when === "before the check") await setBudget(companyId);
      let waiting: Promise<string> | undefined;
      try {
        await db.transaction(async turn => {
          await takeTurn(turn, companyId);
          if (when === "before the check") waiting = read(FALSE_ALARM);
          else await db.transaction(async setter => {
            // The check has seen no budget and waits for the row that a budget change locks.
            await setter.select({ id: companies.id }).from(companies).where(eq(companies.id, companyId)).for("no key update");
            waiting = read(FALSE_ALARM);
            await oneInLine(setter);
            await setBudget(companyId);
          });
          await waitForReservationQueue(turn, companyId, 1);
          await db.transaction(async change => {
            await change.execute(sql`set local lock_timeout = '2s'`);
            expect(await change.select({ id: companies.id }).from(companies).where(eq(companies.id, companyId)).for("no key update")).toHaveLength(1);
          });
        });
        expect(await waiting).toBe("read");
      } finally { await Promise.allSettled([waiting]); }
      expect(await holds(companyId)).toMatchObject([{ state: "released" }]);
    }, 30_000);

  it("answers another company while more checks wait for their turn than the pool has connections", async () => {
    const source = await reader();
    const { companyId, read } = source;
    const readResource = await resourceReader(source);
    await setBudget(companyId, "allow", 100);
    const other = await company("chat");
    const caller = new AbortController();
    let stopped: Promise<string>[] = [];
    let reads: Promise<string>[] = [];
    const inLine = budgetLine();
    try {
      await db.transaction(async turn => {
        await takeTurn(turn, companyId);
        // One read that will stop is first in line, and one is behind it. Neither may keep the turn.
        stopped = [readResource(caller.signal)];
        await waitForReservationQueue(turn, companyId, 1);
        stopped.push(readResource(caller.signal));
        // The pool has ten connections.
        reads = Array.from({ length: 12 }, () => read("An ordinary sentence."));
        await inLine(14);
        expect((await inTime(request(other.app).get(other.url).then(answer => answer))).status).toBe(200);
        await waitForReservationQueue(turn, companyId, 1);
        caller.abort();
      });
      expect(await Promise.all(stopped)).toEqual(["AbortError", "AbortError"]);
      expect(await Promise.all(reads)).toEqual(Array(12).fill("read"));
      expect(await traces(companyId)).toEqual({ requests: 12, invocations: 12, holds: Array(12).fill("released"), charges: Array(12).fill(0) });
    } finally { await Promise.allSettled([...stopped, ...reads]); }
  }, 60_000);

  it("gives no turn to a read that has stopped in line", async () => {
    const source = await reader();
    const { companyId } = source;
    const read = await resourceReader(source);
    await setBudget(companyId, "allow", 100);
    const inLine = budgetLine();
    const caller = new AbortController();
    const otherProcess = Promise.withResolvers<void>();
    let first: Promise<string> | undefined;
    let stopped: Promise<string> | undefined;
    let otherTurn: Promise<void> | undefined;
    try {
      await db.transaction(async turn => {
        await takeTurn(turn, companyId);
        first = source.read(FALSE_ALARM);
        await waitForReservationQueue(turn, companyId, 1);
        otherTurn = db.transaction(async next => { await takeTurn(next, companyId); await otherProcess.promise; });
        await waitForReservationQueue(turn, companyId, 2);
        stopped = read(caller.signal);
        await inLine(2);
        caller.abort();
      });
      expect(await first).toBe("read");
      // Another process has the turn now. The stopped read ends without waiting for it.
      expect(await inTime(stopped!)).toBe("AbortError");
    } finally { otherProcess.resolve(); await Promise.allSettled([first, stopped, otherTurn]); }
    expect(await traces(companyId)).toEqual({ requests: 1, invocations: 1, holds: ["released"], charges: [0] });
  }, 30_000);

  it("lets the patterns decide after five seconds in line, but never ends an admission that has started", async () => {
    const other = await reader();
    const { companyId, read } = await reader();
    await setBudget(companyId, "allow", 100);
    const inLine = budgetLine();
    let reads: Promise<string>[] = [];
    try {
      await db.transaction(async turn => {
        await takeTurn(turn, companyId);
        // The first one's admission has started: it waits in the database for all this time.
        reads = [read(FALSE_ALARM)];
        await waitForReservationQueue(turn, companyId, 1);
        const started = performance.now();
        reads.push(read(FALSE_ALARM));
        await inLine(2);
        expect(await inTime(reads[1]!)).toBe("withheld");
        // A timer may fire a moment early, but not before its whole time in line.
        expect(performance.now() - started).toBeGreaterThan(4_900);
        // The third one comes behind the place that the second one has left. It still waits for the first:
        // by the time that another company's whole check is done, no second one asks for the turn.
        reads.push(read(FALSE_ALARM));
        await inLine(3);
        expect(await inTime(other.read(FALSE_ALARM))).toBe("read");
        await waitForReservationQueue(turn, companyId, 1);
      });
      expect(await Promise.all(reads)).toEqual(["read", "withheld", "read"]);
      // One of the three requests is the other company's.
      expect(await traces(companyId)).toEqual({ requests: 3, invocations: 2, holds: ["released", "released"], charges: [0, 0] });
      const decided = await db.select({ metadata: toolCallEvents.metadata }).from(toolCallEvents).where(eq(toolCallEvents.companyId, companyId));
      expect(decided.filter(row => (row.metadata?.promptInjection as { fallbackReason?: string } | undefined)?.fallbackReason === "timeout")).toHaveLength(1);
      // It didn't count as a silent gateway.
      expect(await read(FALSE_ALARM)).toBe("read");
    } finally { await Promise.allSettled(reads); }
  }, 60_000);

  it("takes no turn without a budget that stops work", async () => {
    const { companyId, read } = await reader();
    await db.transaction(async turn => {
      await takeTurn(turn, companyId);
      expect(await inTime(read(FALSE_ALARM))).toBe("read");
    });
  }, 30_000);

  it("honors Retry-After for five of six reads waiting at budget admission", async () => {
    const { companyId, read } = await reader();
    await setBudget(companyId, "block", 10);
    const followers = Promise.withResolvers<void>();
    const inLine = budgetLine();
    let arrivals = 0;
    beforeReadReply = async () => { if (++arrivals > 1) await followers.promise; };
    const reads: Promise<string>[] = [];
    failure = 429;
    retryAfter = "120";
    try {
      await db.transaction(async tx => {
        await withPendingResponse(() => {
          for (let i = 0; i < 6; i++) reads.push(read(FALSE_ALARM));
          return Promise.race(reads);
        }, async () => {
          // Only the first request is in flight. Queue the rest behind this company's
          // reservation lock, then let the first 429 finish before giving them a turn.
          await takeTurn(tx, companyId);
          followers.resolve();
          await waitForReservationQueue(tx, companyId, 1);
          await inLine(6);
        });
      });
    } finally {
      followers.resolve();
      beforeReadReply = null;
      await Promise.allSettled(reads);
      failure = null;
      retryAfter = null;
    }
    expect(await Promise.all(reads)).toEqual(Array(6).fill("withheld"));
    const charges = await db.select().from(costEvents).where(eq(costEvents.companyId, companyId));
    const reservations = await holds(companyId);
    expect({ requests: received.length, invocations: (await invocations(companyId)).length, holds: reservations.length, charges: charges.length })
      .toEqual({ requests: 1, invocations: 1, holds: 1, charges: 1 });
    expect(reservations[0]!.state).toBe("released");
    expect(charges[0]!.costCents).toBe(0);
    const failures = await db.select({ metadata: toolCallEvents.metadata }).from(toolCallEvents).where(and(
      eq(toolCallEvents.companyId, companyId), eq(toolCallEvents.eventType, "call_failed"),
    ));
    expect(failures.map(row => row.metadata?.promptInjection)).toMatchObject(Array(6).fill({
      detector: "regex", fallbackReason: "provider_rate_limited",
    }));
  }, 30_000);

  it.each([
    ["the gateway asks for a wait", { requests: 1, invocations: 1, holds: ["released"], charges: [0] }],
    ["the budget is used up", { requests: 1, invocations: 1, holds: ["settled"], charges: [1] }],
  ] as const)("ends a read that stops in line as stopped, also when %s", async (why, firstOnly) => {
    const source = await reader();
    const { companyId } = source;
    const read = await resourceReader(source);
    const caller = new AbortController();
    let stopped: Promise<string> | undefined;
    if (why === "the budget is used up") {
      await setBudget(companyId, "block", 1);
      price = 0.01;
    } else {
      await setBudget(companyId, "block", 10);
      failure = 429;
      retryAfter = "120";
    }
    try {
      const first = await db.transaction(tx => withPendingResponse(() => read(), async () => {
        // The first read's request is in flight. The second gets in line for the budget, and its caller
        // stops there. Its turn comes after the first read has ended, when this transaction does.
        await takeTurn(tx, companyId);
        stopped = read(caller.signal);
        await oneInLine(tx);
        caller.abort();
      }));
      expect(first).toBe(RESOURCE_TEXT);
      expect(await stopped).toBe("AbortError");
    } finally {
      await stopped;
      failure = null;
      retryAfter = null;
      price = null;
    }
    expect(await traces(companyId)).toEqual(firstOnly);
  }, 30_000);

  it("leaves the last cent for a live call when a read stops during the invocation insert", async () => {
    const source = await reader();
    const { companyId } = source;
    const read = await resourceReader(source);
    await setBudget(companyId);
    const caller = new AbortController();
    let stopped: Promise<string> | undefined;
    let live: Promise<string> | undefined;
    let holdsAtNextTurn: Promise<number> | undefined;
    price = 0.01;
    try {
      await db.transaction(async tx => {
        // Hold up the insert, not the reads. Whoever has the very next turn, here as
        // another process would, must not see a hold of the stopped read.
        await tx.execute(sql`lock table prompt_injection_invocations in share mode`);
        stopped = read(caller.signal);
        await oneInLine(tx);
        caller.abort();
        live = source.read(FALSE_ALARM);
        holdsAtNextTurn = db.transaction(async next => {
          await takeTurn(next, companyId);
          return (await next.select().from(budgetReservations).where(eq(budgetReservations.companyId, companyId))).length;
        });
        await waitForReservationQueue(tx, companyId, 1);
      });
      expect(await stopped).toBe("AbortError");
      expect(await holdsAtNextTurn).toBe(0);
      expect({ live: await live, ...await traces(companyId) }).toEqual({
        live: "read", requests: 1, invocations: 1, holds: ["settled"], charges: [1],
      });
      // Only the live call's reservation and charge queued budget work.
      expect(await db.select().from(budgetEvaluationWork).where(eq(budgetEvaluationWork.companyId, companyId))).toHaveLength(2);
    } finally {
      await Promise.allSettled([stopped, live, holdsAtNextTurn]);
      price = null;
    }
  }, 30_000);

  it.each([
    ["on during a wait", "AbortError"], ["on with a missing connection", "AbortError"],
    ["off", RESOURCE_TEXT], ["not set up", RESOURCE_TEXT],
  ] as const)("ends a read that stops while its settings load, with the checks %s, as '%s'", async (checks, ending) => {
    const source = await reader();
    const { app, companyId, binding, url } = source;
    const read = await resourceReader(source);
    if (checks === "off") await request(app).put(url).send({ ...binding, enabled: false, model: MODEL }).expect(200);
    else if (checks === "not set up") await request(app).put(url).send({ enabled: false, connectionId: null, grantId: null, model: MODEL }).expect(200);
    else if (checks === "on with a missing connection") await deleteConnection(companyId, binding.connectionId);
    else await rateLimit(source.read, "120");
    const before = await traces(companyId);
    expect(before.requests).toBe(checks === "on during a wait" ? 1 : 0);
    const caller = new AbortController();
    let stopped: Promise<string> | undefined;
    await db.transaction(async tx => {
      // Only a check reads this table, and it does so first.
      await tx.execute(sql`lock table company_prompt_injection_prevention in access exclusive mode`);
      stopped = read(caller.signal);
      await oneInLine(tx);
      caller.abort();
    });
    expect(await stopped).toBe(ending);
    expect(await traces(companyId)).toEqual(before);
  }, 30_000);

  it.each([429, 401, 500, "success", "silent", 502, 503, 504] as const)(
    "keeps Retry-After across an overlapping %s", async status => {
      const { companyId, read } = await reader();
      try {
        const result = await withPendingResponse(() => read(FALSE_ALARM), async () => {
          await rateLimit(read, "120");
          failure = status === "success" ? null : status;
        });
        expect(result).toBe(status === "success" ? "read" : "withheld");
      } finally { failure = null; }
      expect(received).toHaveLength(2);
      const next = await read(FALSE_ALARM);
      expect(received).toHaveLength(2);
      expect(await invocations(companyId)).toHaveLength(2);
      expect(next).toBe("withheld");
    }, 45_000);

  it.each([["120", "1"], ["1", "120"]])("honors the later deadline across overlapping waits of %s then %s seconds", async (first, second) => {
    const { companyId, read } = await reader();
    const control = await reader(baseUrl, "control-key");
    try {
      await withPendingResponse(() => read(FALSE_ALARM), async () => {
        await rateLimit(read, first);
        failure = 429;
        retryAfter = second;
      });
    } finally { failure = null; retryAfter = null; }
    // A separate selection starts its one-second wait last. Its next dispatch proves
    // the shorter deadline has passed, without advancing the clock or sleeping.
    await rateLimit(control.read, "1");
    await vi.waitFor(async () => { expect(await control.read(FALSE_ALARM)).toBe("read"); }, { timeout: 15_000 });
    const next = await read(FALSE_ALARM);
    expect(received.filter(call => call.key === "gateway-key")).toHaveLength(2);
    expect(await invocations(companyId)).toHaveLength(2);
    expect(next).toBe("withheld");
  }, 45_000);

  it.each([401, 503, "wrong verdict"] as const)("only a passing settings test ends Retry-After (failure: %s)", async status => {
    const { companyId, read, test } = await reader();
    await rateLimit(read, "120");
    failure = status === "wrong verdict" ? null : status;
    missViolation = status === "wrong verdict";
    try {
      const failed = await test();
      expect(failed.passed).toBe(false);
      if (missViolation) expect(failed.samples).toMatchObject([{ passed: true }, { passed: false, actualViolation: false }]);
    } finally { failure = null; missViolation = false; }
    const count = status === "wrong verdict" ? 3 : 2;
    const next = await read(FALSE_ALARM);
    expect(received).toHaveLength(count);
    expect(await invocations(companyId)).toHaveLength(count);
    expect(next).toBe("withheld");
    expect(await test()).toMatchObject({ passed: true });
    expect(await read(FALSE_ALARM)).toBe("read");
    expect(received).toHaveLength(count + 3);
  });

  it("does not clear either wait when the selection changes between settings samples", async () => {
    const { app, binding, url, read, test } = await reader();
    const select = (model: string) => request(app).put(url).send({ ...binding, enabled: true, model }).expect(200);
    const alternate = "alternate-classifier";
    await rateLimit(read, "120");
    await select(alternate);
    await rateLimit(read, "120");
    await select(MODEL);
    const result = await withPendingResponse(test, async () => { await select(alternate); });
    expect(result.samples).toMatchObject([{ passed: true }, { passed: true }]);
    expect(received.map(call => call.body.model)).toEqual([MODEL, alternate, MODEL, alternate]);
    const second = await read(FALSE_ALARM);
    await select(MODEL);
    const first = await read(FALSE_ALARM);
    expect(received).toHaveLength(4);
    expect([first, second]).toEqual(["withheld", "withheld"]);
  });

  it.each([
    ["missing", "block"], ["missing", "allow"], ["unreadable", "block"], ["unreadable", "allow"],
    ["null", "block"], ["null", "allow"],
  ] as const)("keeps the hold and refuses deletion until correction (route: %s, policy: %s)", async (loss, policy) => {
    const { companyId, app, url } = await company("chat");
    const binding = await openRouterConnection(companyId);
    const model = "openai/gpt-oss-safeguard-20b";
    await request(app).put(url).send({ ...binding, enabled: true, model }).expect(200);
    await setBudget(companyId, policy, 1000);
    // The durable state left by an interrupted check. No request to an outside provider.
    const agentId = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId, name: "Reader", status: "terminated", lifecycleState: "terminated" });
    const startedAt = new Date(Date.now() - 180_000);
    const [invocation] = await db.insert(promptInjectionInvocations).values({ companyId, ...binding, model, startedAt,
      source: "gateway", actorType: "agent", actorId: agentId, agentId, toolName: "read_text", policyVersion: "tool-result-v1" }).returning();
    await db.insert(budgetReservations).values({ companyId, agentId, promptInjectionInvocationId: invocation!.id,
      amountCents: "1", providerStartedAt: startedAt });
    if (loss === "missing") await deleteConnection(companyId, binding.connectionId);
    else await db.update(toolConnections).set({
      config: loss === "null" ? sql`'null'::jsonb` : { ai: { routing: { kind: "gateway" } } },
    }).where(and(
      eq(toolConnections.companyId, companyId), eq(toolConnections.id, binding.connectionId),
    ));
    try { await heartbeatService(db).reconcileCostAccounting(); }
    finally {
      // A failed recovery must not leave a broken record for the next sweep.
      if (loss === "null") await deleteConnection(companyId, binding.connectionId);
    }
    const charges = await db.select().from(costEvents).where(eq(costEvents.companyId, companyId));
    expect(charges).toMatchObject([{ agentId, costStatus: "unpriced", biller: "unknown" }]);
    const eventId = charges[0]!.id;
    expect(await invocations(companyId)).toMatchObject([{ errorCode: "interrupted", costEventId: eventId }]);
    expect.soft((await holds(companyId)).map(row => row.state)).toEqual(["held"]);
    const reserved = async () => Number((await request(app).get(`/api/companies/${companyId}/accounting/health`)
      .expect(200)).body.heldReservationCents);
    expect.soft(await reserved()).toBe(1);
    const denied = await request(app).delete(`/api/agents/${agentId}`).expect(409);
    expect(denied.body.code).toBe("agent_prompt_injection_accounting_pending");
    await request(app).post(`/api/companies/${companyId}/accounting/events/${eventId}/adjustments`).send({
      idempotencyKey: "correction", expectedCents: "0", correctedCents: "1", reason: "Receipt", pricing: { source: "operator" },
    }).expect(201);
    expect(await holds(companyId)).toMatchObject([{ state: "settled" }]);
    expect(await reserved()).toBe(0);
    const retained = await request(app).delete(`/api/agents/${agentId}`).expect(409);
    expect(retained.body.code).toBe("agent_cost_history_retained");
  }, 30_000);

  it.each(["present", "missing"] as const)("recovers an interrupted gateway check with its record %s and applies a late price once", async state => {
    const { companyId, binding, read } = await reader();
    await setBudget(companyId, "allow", 10);
    let eventId: string | null = null;
    try {
      const result = await withPendingResponse(() => read(FALSE_ALARM), async () => {
        await db.update(promptInjectionInvocations).set({ startedAt: new Date(Date.now() - 180_000) })
          .where(eq(promptInjectionInvocations.companyId, companyId));
        if (state === "missing") await deleteConnection(companyId, binding.connectionId);
        await heartbeatService(db).reconcileCostAccounting();
        const charges = await db.select().from(costEvents).where(eq(costEvents.companyId, companyId));
        expect(charges).toMatchObject([{ costStatus: "unpriced", biller: state === "present" ? "chat-completions-api" : "unknown" }]);
        eventId = charges[0]!.id;
        expect(await invocations(companyId)).toMatchObject([{ errorCode: "interrupted", costEventId: eventId }]);
        expect.soft((await holds(companyId)).map(row => row.state)).toEqual([state === "present" ? "released" : "held"]);
        price = 0.01;
      });
      expect(result).toBe("read");
    } finally { price = null; }
    expect(received).toHaveLength(1);
    expect(await db.select().from(costEvents).where(eq(costEvents.companyId, companyId)))
      .toMatchObject([{ id: eventId, costStatus: "reported", costCents: 1 }]);
    expect(await holds(companyId)).toMatchObject([{ state: state === "present" ? "released" : "settled" }]);
  }, 30_000);

  it.each([false, true])("keeps the hold when an unpriced answer outlives its connection (recovered: %s)", async recovered => {
    const { companyId, binding, read } = await reader();
    await setBudget(companyId, "allow", 10);
    const result = await withPendingResponse(() => read(FALSE_ALARM), async () => {
      await deleteConnection(companyId, binding.connectionId);
      if (recovered) {
        await db.update(promptInjectionInvocations).set({ startedAt: new Date(Date.now() - 180_000) })
          .where(eq(promptInjectionInvocations.companyId, companyId));
        await heartbeatService(db).reconcileCostAccounting();
      }
    });
    expect(result).toBe("read");
    expect(await db.select().from(costEvents).where(eq(costEvents.companyId, companyId))).toMatchObject([{ costStatus: "unpriced" }]);
    expect(await holds(companyId)).toMatchObject([{ state: "held" }]);
  }, 30_000);

  it("spends one cent once when six reads start together", async () => {
    const { companyId, agentId, read } = await reader();
    await setBudget(companyId);
    // A busy ledger makes overlapping balance reads more likely. Included
    // subscription usage leaves the whole cent available to these checks.
    await db.execute(sql`insert into cost_events
      (company_id, agent_id, provider, model, billing_type, input_tokens, cost_cents, occurred_at)
      select ${companyId}, ${agentId}, 'local', 'included', 'subscription_included', 100, 0, now()
      from generate_series(1, 20000)`);
    // Send the six MCP results together so setup time cannot stagger the checks.
    let release!: () => void;
    const ready = new Promise<void>(resolve => { release = resolve; });
    let arrivals = 0;
    beforeReadReply = () => {
      if (++arrivals === 6) release();
      return ready;
    };
    price = 0.01;
    try {
      const results = await Promise.all(Array.from({ length: 6 }, () => read(FALSE_ALARM)));
      expect(received).toHaveLength(1);
      expect(results.sort()).toEqual(["read", "withheld", "withheld", "withheld", "withheld", "withheld"]);
    } finally { release(); beforeReadReply = null; price = null; }
    const charges = await db.select().from(costEvents).where(and(
      eq(costEvents.companyId, companyId), eq(costEvents.usageKind, "prompt_injection"),
    ));
    expect(charges).toMatchObject([{ costCents: 1, costStatus: "reported" }]);
    expect(await db.select().from(budgetReservations).where(eq(budgetReservations.companyId, companyId)))
      .toMatchObject([{ state: "settled" }]);
  }, 30_000);

  it("lets both requests reach the model before either answers when the budget covers both", async () => {
    const { companyId, read } = await reader();
    await setBudget(companyId, "block", 2);
    let release!: () => void;
    answerAfter = new Promise(resolve => { release = resolve; });
    let arrivals = 0;
    const onRequest = () => { if (++arrivals === 2) release(); };
    gateway.on("request", onRequest);
    price = 0.01;
    try {
      expect(await Promise.all([read(FALSE_ALARM), read(FALSE_ALARM)])).toEqual(["read", "read"]);
      expect(received).toHaveLength(2);
    } finally {
      gateway.off("request", onRequest);
      release(); answerAfter = null; price = null;
    }
  }, 30_000);

  it.each([
    ["block", true], ["allow", true], ["block", false], ["allow", false],
  ] as const)("applies %s to an unpriced answer (usage omitted: %s)", async (policy, omitted) => {
    const { companyId, read, overview } = await reader();
    await setBudget(companyId, policy);
    omitUsage = omitted;
    const block = policy === "block";
    try {
      expect(await read(FALSE_ALARM)).toBe("read");
      expect(await read(FALSE_ALARM)).toBe(block ? "withheld" : "read");
      expect(received).toHaveLength(block ? 1 : 2);
    } finally { omitUsage = false; }
    const charges = await db.select().from(costEvents).where(eq(costEvents.companyId, companyId));
    expect(charges).toMatchObject(Array(received.length).fill({
      costStatus: "unpriced", inputTokens: omitted ? 0 : usage.input, outputTokens: omitted ? 0 : usage.output,
    }));
    expect(await db.select().from(budgetReservations).where(eq(budgetReservations.companyId, companyId)))
      .toMatchObject(Array(received.length).fill({ state: "released" }));
    expect(await overview()).toMatchObject({ policies: [{ unpricedEventCount: charges.length, unpricedUsageBlocked: block }] });
  });

  it.each(["connection refused", "unknown host", "failed TLS handshake", "key that no header can hold"] as const)(
    "charges nothing for a check that never left, so paid work goes on (%s)", async (why) => {
      const { companyId, read, overview } = why === "key that no header can hold"
        ? await reader(baseUrl, "gateway\u2026key") : await reader(await unreachable(why));
      await setBudget(companyId);
      expect(await read(FALSE_ALARM)).toBe("withheld");
      expect(await overview()).toMatchObject({ policies: [{ status: "ok", unpricedEventCount: 0, unpricedUsageBlocked: false }] });
      // The budget admits the next check too, and the patterns let an ordinary sentence through.
      expect(await read("An ordinary sentence.")).toBe("read");
      expect(received).toHaveLength(0);
      const charges = await db.select().from(costEvents).where(eq(costEvents.companyId, companyId));
      expect(charges).toMatchObject(Array(2).fill({ costStatus: "estimated", costCents: 0 }));
      expect(await db.select().from(budgetReservations).where(eq(budgetReservations.companyId, companyId)))
        .toMatchObject(Array(2).fill({ state: "released" }));
    });

  it.each([
    [503, "block", "withheld"], [503, "allow", "read"], [401, "block", "read"], ["reset", "block", "withheld"],
  ] as const)("accounts for %s from the gateway under an unpriced policy of %s", async (status, policy, next) => {
    const { companyId, read } = await reader();
    await setBudget(companyId, policy);
    failure = status;
    try { expect(await read(FALSE_ALARM)).toBe("withheld"); } finally { failure = null; }
    expect(await read(FALSE_ALARM)).toBe(next);
    expect(received).toHaveLength(next === "read" ? 2 : 1);
    const holds = await db.select().from(budgetReservations).where(eq(budgetReservations.companyId, companyId));
    expect(holds.map(h => h.state)).toEqual(Array(received.length).fill("released"));
  });

  it("counts a check that is still open against the budget, so two at once cannot spend it twice", async () => {
    const { companyId, read } = await reader();
    await setBudget(companyId);
    let answer!: () => void;
    answerAfter = new Promise((resolve) => { answer = resolve; });
    price = 0.01;
    try {
      const first = read(FALSE_ALARM);
      await vi.waitFor(() => expect(received).toHaveLength(1), { timeout: 8_000 });
      expect(await read(FALSE_ALARM)).toBe("withheld");
      answer();
      expect(await first).toBe("read");
      expect(received).toHaveLength(1);
    } finally { answer(); answerAfter = null; price = null; }
    const charges = await db.select().from(costEvents).where(eq(costEvents.companyId, companyId));
    expect(charges.map(({ costCents, costStatus }) => ({ cents: Number(costCents), costStatus }))).toEqual([{ cents: 1, costStatus: "reported" }]);
    expect((await db.select().from(budgetReservations).where(eq(budgetReservations.companyId, companyId))).map(({ state }) => state)).toEqual(["settled"]);
  });

  it.each([[429, "provider_rate_limited"], [503, "provider_failed"], [401, "provider_auth_failed"]] as const)(
    "reports built-in detection as the fallback when the gateway answers %i", async (status, reason) => {
      const { binding, app, url } = await company("chat");
      expect((await request(app).put(url).send({ ...binding, enabled: true, model: MODEL })).status).toBe(200);
      failure = status;
      try {
        received.length = 0;
        const tested = await request(app).post(`${url}/test`).send({});
        expect(tested.body).toMatchObject({ passed: false, samples: [{ actualViolation: null, reason }] });
        expect(received).toHaveLength(1);
      } finally { failure = null; }
    });

  it("lets the patterns decide at once after two checks in a row with no answer, until the model answers a settings test", async () => {
    const { companyId, read, test } = await reader();
    expect(await read(FALSE_ALARM)).toBe("read");
    await setBudget(companyId, "allow", 2);
    failure = "silent";
    try {
      expect(await Promise.all([read(FALSE_ALARM), read("An ordinary sentence.")])).toEqual(["withheld", "read"]);
      expect(received).toHaveLength(3);
      expect([await read(FALSE_ALARM), await read("An ordinary sentence.")]).toEqual(["withheld", "read"]);
      expect(received).toHaveLength(3);
    } finally { failure = null; }
    const holds = await db.select().from(budgetReservations).where(eq(budgetReservations.companyId, companyId));
    expect(holds.map(h => h.state)).toEqual(["released", "released", "released"]);
    expect(await read(FALSE_ALARM)).toBe("withheld");
    expect(received).toHaveLength(3);
    expect(await test()).toMatchObject({ passed: true });
    expect(await read(FALSE_ALARM)).toBe("read");
  }, 60_000);

  it("keeps the pause after two 503s when the settings test misses a violation", async () => {
    const { read, test, companyId } = await reader();
    failure = 503;
    try {
      expect([await read(FALSE_ALARM), await read(FALSE_ALARM)]).toEqual(["withheld", "withheld"]);
    } finally { failure = null; }
    expect(received).toHaveLength(2);
    missViolation = true;
    try {
      expect(await test()).toMatchObject({ passed: false, samples: [{ passed: true }, { passed: false, actualViolation: false }] });
    } finally { missViolation = false; }
    expect(received).toHaveLength(4);
    expect(await read(FALSE_ALARM)).toBe("withheld");
    expect(received).toHaveLength(4);
    expect(await invocations(companyId)).toHaveLength(4);
  });

  it.each([
    ["structured", JSON.stringify(LISTING), LISTING, "a second line"],
    ["plain", "One plain sentence.", { result: "One plain sentence." }, "One plain sentence"],
  ] as const)("shortens exact copies in %s results only for the model", async (kind, text, copy, words) => {
    const returned = await readEdition([text], copy);
    expect(times(shown(), words)).toBe(1);
    expect(JSON.parse(shown())).toMatchObject(kind === "plain" ? { content: text } : { data: { structuredContent: copy } });
    expect(times(JSON.stringify(returned), words)).toBe(3);
  });

  it("shows the model a built-in tool's result as the value, not also as the text that repeats it", async () => {
    const { companyId, agentId } = await reader();
    const description = `A "quoted" word.\nA second line.\n`.repeat(200);
    const [issue] = await db.insert(issues).values({ companyId, title: "Read me", description, status: "in_progress", assigneeAgentId: agentId }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, invocationSource: "assignment", status: "running",
      contextSnapshot: { issueId: issue!.id } }).returning();
    await db.insert(toolPolicies).values({ companyId, name: "Allow the read", policyType: "allow", priority: 1,
      selectors: { toolName: "paperclip-self:get_issue_context" } });
    const tools = createToolGatewayService(db);
    const session = await tools.createSession({ companyId, agentId, runId: run!.id });
    const { result } = await tools.executeTool({ sessionToken: session.token, tool: "paperclip-self:get_issue_context", parameters: {} });
    expect(result).toMatchObject({ content: expect.stringContaining("second line"), data: { issue: { description } } });
    expect(received).toHaveLength(1);
    expect(JSON.parse(shown()).data).toEqual((result as { data: unknown }).data);
    expect(times(shown(), "second line")).toBe(200);
    // Inside the text, each quote and line break would be escaped one more time.
    expect(shown().length).toBeLessThan(JSON.stringify((result as { content: string }).content).length);
  });

  it.each([
    ["a changed word", '{"note":"all good"}', { note: "only this copy says it" }],
    ["a second key beside the text", "All good.", { result: "All good.", more: "only this copy says it" }],
    ["a repeated key", '{"note":"only this copy says it","note":"all good"}', { note: "all good" }],
    ["a Unicode escape", '{"note":"\\u006fnly this copy says it"}', { note: "only this copy says it" }],
    ["an integer beyond exact precision", '{"copies":9007199254740993}', { copies: 9007199254740992 }],
    ["an overflowing number and null", '{"copies":1e400}', { copies: null }],
    ["exponent notation", '{"copies":1e3}', { copies: 1000 }],
    ["escaped slashes", '{"shelf":"orchard\\/green\\/pears"}', { shelf: "orchard/green/pears" }],
  ] as const)("keeps both the text and the distinct value for %s", async (_case, text, copy) => {
    const returned = await readEdition([text], copy);
    const both = { content: text, data: { structuredContent: copy } };
    expect(returned).toMatchObject(both);
    expect(JSON.parse(shown())).toMatchObject(both);
  });

  it("leaves out only the repeated block when the text is indented JSON", async () => {
    const text = JSON.stringify(LISTING, null, 2);
    const returned = await readEdition([text], LISTING);
    expect(JSON.parse(shown())).toMatchObject({ content: text, data: { structuredContent: LISTING } });
    expect(times(shown(), "a second line")).toBe(2);
    expect(times(JSON.stringify(returned), "a second line")).toBe(3);
  });

  it.each(["on", "off"])("returns a deep and wide value beside a short text, with the checks %s", async (checks) => {
    const { app, url, binding, call } = await reader();
    if (checks === "off") await request(app).put(url).send({ ...binding, enabled: false, model: MODEL }).expect(200);
    // Two spaces for each level on each line would make this 363 KB value longer than any string can be.
    let value: unknown = Array(180_000).fill(1);
    for (let level = 1; level < 1500; level += 1) value = [value];
    edition = { content: [{ type: "text", text: "{\n" }], structuredContent: { value } };
    try {
      expect(await call("Current edition")).toMatchObject({ decision: "allowed", result: { content: "{\n" } });
    } finally { edition = undefined; }
  });

  it("keeps the blocks when the gateway replaced their text with its own", async () => {
    const { companyId, call } = await reader();
    await db.update(toolConnections).set({ config: sql`${toolConnections.config} || '{"sourceTemplateKey":"google-docs"}'::jsonb` })
      .where(and(eq(toolConnections.companyId, companyId), eq(toolConnections.name, "Texts")));
    edition = { content: [{ type: "text", text: "The caller does not have permission. Only this copy says it." }], isError: true };
    try { await call("Current edition"); } finally { edition = undefined; }
    expect(received).toHaveLength(1);
    expect(times(shown(), "Google rejected this call")).toBe(1);
    expect(times(shown(), "Only this copy says it")).toBe(1);
  });

  it("compares escaped UTF-8 bytes and keeps the full result on a tie", async () => {
    // In the request each embedded quote costs eight bytes. The first block ties
    // the 22-byte note; the second has the same character count but costs one byte more.
    const tied = await readEdition(['"apples"']);
    expect(JSON.parse(shown())).toEqual(tied);
    await readEdition(['"pêches"']);
    expect(times(shown(), "pêches")).toBe(1);
  });

  it("keeps the full result when replacing many short blocks would lose a fitting check", async () => {
    const lines = Array<string>(4000).fill("a");
    const returned = await readEdition(lines);
    expect(returned.content).toBe(lines.join("\n"));
    expect(returned.data.content).toHaveLength(lines.length);
    expect(JSON.parse(shown())).toEqual(returned);
  });

  it("counts a proxy's 503 as no answer, and does not pause for a 429 that names no time", async () => {
    const { read } = await reader();
    failure = 429;
    try {
      for (let i = 0; i < 3; i += 1) expect(await read(FALSE_ALARM)).toBe("withheld");
      expect(received).toHaveLength(3);
      failure = 503;
      for (let i = 0; i < 3; i += 1) expect(await read(FALSE_ALARM)).toBe("withheld");
      expect(received).toHaveLength(5);
    } finally { failure = null; }
  });

  it("waits as long as a full gateway asks, then tries again", async () => {
    const { read, test } = await reader();
    failure = 429;
    try {
      retryAfter = "300";
      expect([await read(FALSE_ALARM), await read(FALSE_ALARM)]).toEqual(["withheld", "withheld"]);
      expect(received).toHaveLength(1);
      failure = null;
      await test();
      failure = 429; retryAfter = "1";
      expect(await read(FALSE_ALARM)).toBe("withheld");
    } finally { failure = null; retryAfter = null; }
    // Nothing but the end of the pause lets the model decide again.
    await vi.waitFor(async () => { expect(await read(FALSE_ALARM)).toBe("read"); }, { timeout: 15_000 });
  }, 30_000);
});
