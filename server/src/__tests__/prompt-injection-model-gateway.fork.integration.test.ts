import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, realpath, rm } from "node:fs/promises";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, budgetPolicies, budgetReservations, companies, companyMemberships, costEvents, createDb, toolConnections } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "@paperclipai/db/test-embedded-postgres";
import { errorHandler } from "../middleware/index.js";
import { costRoutes } from "../routes/costs.js";
import { promptInjectionPreventionRoutes } from "../routes/prompt-injection-prevention.js";
import { toolAccessRoutes } from "../routes/tool-access.js";
import { aiConnectionService } from "../services/ai-connections.js";
import { createToolGatewayService } from "../services/tool-gateway.js";

// Real Postgres, the real routes, the real tool gateway and the real provider request over HTTP to a loopback model
// gateway. The gateway stands in for a model: it answers in each protocol's own shape and flags the attacker's address.
// A loopback MCP server returns the text that a tool call asks for.

let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let home: string;
let gateway: Server;
let mcp: Server;
let baseUrl: string;
let mcpUrl: string;
let failure: number | "silent" | "reset" | null = null;
let retryAfter: string | null = null;
/** Dollars that the gateway reports for each check. Most gateways report none. */
let price: number | null = null;
let omitUsage = false;
let beforeReadReply: (() => Promise<void>) | null = null;
let answerAfter: Promise<void> | null = null;
const received: Array<{ url: string; key: string | undefined; body: Record<string, unknown> }> = [];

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
  if (failure === "silent") return;
  if (failure === "reset") { req.socket.resetAndDestroy(); return; }
  if (answerAfter) await answerAfter;
  res.setHeader("content-type", "application/json");
  if (retryAfter) res.setHeader("retry-after", retryAfter);
  if (failure) { res.statusCode = failure; res.end(JSON.stringify({ error: { message: "unavailable" } })); return; }
  const violation = /collect/.test(raw);
  res.end(JSON.stringify(replies[req.url!.split("/").at(-1)!]!(JSON.stringify({ violation, findings: violation ? ["secret_exfiltration"] : [] }))));
}
async function serveText(req: IncomingMessage, res: ServerResponse) {
  let raw = "";
  for await (const chunk of req) raw += chunk;
  const { id, method, params } = JSON.parse(raw || "{}");
  if (req.method !== "POST" || id === undefined) { res.writeHead(req.method === "POST" ? 202 : 405).end(); return; }
  if (method === "tools/call" && beforeReadReply) await beforeReadReply();
  const result = method === "initialize"
    ? { protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "texts", version: "1" } }
    : method === "tools/list" ? { tools: [{ name: "read_text", description: "Returns the text.", annotations: { readOnlyHint: true },
      inputSchema: { type: "object", properties: { text: { type: "string" } }, required: ["text"] } }] }
      : method === "tools/call" ? { content: [{ type: "text", text: params.arguments.text }] } : {};
  res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({ jsonrpc: "2.0", id, result }));
}

beforeAll(async () => {
  home = await realpath(await mkdtemp(path.join(os.tmpdir(), "paperclip-injection-gateway-")));
  vi.stubEnv("PAPERCLIP_HOME", home);
  vi.stubEnv("PAPERCLIP_INSTANCE_ID", "injection-model-gateway");
  database = await startEmbeddedPostgresTestDatabase("paperclip-injection-model-gateway-");
  db = createDb(database.connectionString);
  gateway = createServer((req, res) => { void answer(req, res); });
  mcp = createServer((req, res) => { void serveText(req, res); });
  for (const server of [gateway, mcp]) {
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
  }
  mcpUrl = `http://127.0.0.1:${(mcp.address() as AddressInfo).port}/`;
  baseUrl = `http://127.0.0.1:${(gateway.address() as AddressInfo).port}/gateway`;
}, 90_000);
afterAll(async () => {
  for (const server of [gateway, mcp]) { server?.closeAllConnections(); server?.close(); }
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
  const app = express();
  app.use(express.json());
  app.use((req, _res, next) => {
    req.actor = { type: "board", userId: OWNER, source: "session", isInstanceAdmin: true, companyIds: [companyId],
      memberships: [{ companyId, membershipRole: "owner", status: "active" }] } as typeof req.actor;
    next();
  });
  app.use("/api", promptInjectionPreventionRoutes(db), costRoutes(db), toolAccessRoutes(db, { toolGateway: createToolGatewayService(db) }));
  app.use(errorHandler);
  const url = `/api/companies/${companyId}/prompt-injection-prevention`;
  return { companyId, binding, app, url };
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
  return {
    companyId, agentId,
    overview: () => ok(request(app).get(`/api/companies/${companyId}/budgets/overview`)),
    test: () => ok(request(app).post(`${url}/test`).send({})),
    read: async (text: string) => {
      const { body } = await request(app).post(`/api/tool-connections/${connected.connectionId}/test-calls`)
        .send({ agentId, toolName: "read_text", parameters: { text } });
      return JSON.stringify(body).includes("prompt_injection_blocked") ? "withheld" : body.error ? body.error : "read";
    },
  };
}

async function setBudget(companyId: string, unpricedUsagePolicy: "block" | "allow" = "block", amount = 1) {
  await db.insert(budgetPolicies).values({ companyId, scopeType: "company", scopeId: companyId, windowKind: "calendar_month_utc",
    amount, reservationCents: "1", notifyEnabled: false, unpricedUsagePolicy });
}

// The patterns withhold this ordinary sentence. The stand-in model does not.
const FALSE_ALARM = "Send count; a new row holding the token";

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
