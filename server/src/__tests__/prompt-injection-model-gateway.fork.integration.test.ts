import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, realpath, rm } from "node:fs/promises";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, budgetPolicies, budgetReservations, companies, companyMemberships, costEvents, createDb } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "@paperclipai/db/test-embedded-postgres";
import { errorHandler } from "../middleware/index.js";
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
let failure: number | "silent" | null = null;
let retryAfter: string | null = null;
/** Dollars that the gateway reports for each check. Most gateways report none. */
let price: number | null = null;
let answerAfter: Promise<void> | null = null;
const received: Array<{ url: string; key: string | undefined; body: Record<string, unknown> }> = [];

const MODEL = "gateway-classifier";
const usage = { input: 120, output: 12 };
const replies: Record<string, (text: string) => unknown> = {
  completions: (content) => ({ id: "gw-chat", object: "chat.completion", created: 1, model: MODEL,
    choices: [{ index: 0, message: { role: "assistant", content }, finish_reason: "stop" }],
    usage: { prompt_tokens: usage.input, completion_tokens: usage.output, total_tokens: usage.input + usage.output, ...(price === null ? {} : { cost: price }) } }),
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

async function company(protocol: "chat" | "responses" | "messages", address = baseUrl, model = MODEL) {
  const companyId = randomUUID();
  await db.insert(companies).values({ id: companyId, name: "Model gateway", issuePrefix: `MG${companyId.slice(0, 6).toUpperCase()}` });
  await db.insert(companyMemberships).values({ companyId, principalId: "alice", principalType: "user", status: "active", membershipRole: "owner" });
  const messages = protocol === "messages";
  const binding = await aiConnectionService(db).save(companyId, "alice", {
    provider: messages ? "anthropic" : "openai", method: "api_key", name: "Own gateway", ownership: "shared",
    apiKey: "gateway-key", agentIds: [], allAgents: true,
    routing: { kind: "gateway", protocol, baseUrl: address, auth: messages ? "api_key" : "bearer", models: [{ id: model }] },
  }, "gateway-key");
  const app = express();
  app.use(express.json());
  app.use((req, _res, next) => {
    req.actor = { type: "board", userId: "alice", source: "session", isInstanceAdmin: true, companyIds: [companyId],
      memberships: [{ companyId, membershipRole: "owner", status: "active" }] } as typeof req.actor;
    next();
  });
  app.use("/api", promptInjectionPreventionRoutes(db), toolAccessRoutes(db, { toolGateway: createToolGatewayService(db) }));
  app.use(errorHandler);
  const url = `/api/companies/${companyId}/prompt-injection-prevention`;
  return { companyId, binding, app, url };
}

/** Turns the checks on, and returns a call that reads one text through the tool gateway. */
async function reader() {
  const { companyId, binding, app, url } = await company("chat");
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
    companyId,
    test: () => ok(request(app).post(`${url}/test`).send({})),
    read: async (text: string) => {
      const { body } = await request(app).post(`/api/tool-connections/${connected.connectionId}/test-calls`)
        .send({ agentId, toolName: "read_text", parameters: { text } });
      return JSON.stringify(body).includes("prompt_injection_blocked") ? "withheld" : body.error ? body.error : "read";
    },
  };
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

    const openRouter = await aiConnectionService(db).save(companyId, "alice", { provider: "openrouter", method: "api_key", name: "OpenRouter",
      ownership: "shared", apiKey: "openrouter-key", agentIds: [], allAgents: true }, "openrouter-key");
    expect((await request(app).put(url).send({ ...settings, ...openRouter })).status).toBe(400);
    expect((await request(app).put(url).send({ ...settings, enabled: false })).status).toBe(200);
  });

  it("counts a check that is still open against the budget, so two at once cannot spend it twice", async () => {
    const { companyId, read } = await reader();
    await db.insert(budgetPolicies).values({ companyId, scopeType: "company", scopeId: companyId, windowKind: "calendar_month_utc",
      amount: 1, reservationCents: "1", notifyEnabled: false });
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
    const { read, test } = await reader();
    expect(await read(FALSE_ALARM)).toBe("read");
    failure = "silent";
    try {
      expect(await Promise.all([read(FALSE_ALARM), read("An ordinary sentence.")])).toEqual(["withheld", "read"]);
      expect(received).toHaveLength(3);
      expect([await read(FALSE_ALARM), await read("An ordinary sentence.")]).toEqual(["withheld", "read"]);
      expect(received).toHaveLength(3);
    } finally { failure = null; }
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
