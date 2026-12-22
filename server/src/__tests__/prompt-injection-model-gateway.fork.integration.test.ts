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
import { budgetReservations, companies, companyMemberships, costEvents, createDb } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "@paperclipai/db/test-embedded-postgres";
import { errorHandler } from "../middleware/index.js";
import { promptInjectionPreventionRoutes } from "../routes/prompt-injection-prevention.js";
import { aiConnectionService } from "../services/ai-connections.js";

// Real Postgres, the real settings routes and the real provider request over HTTP to a loopback model gateway.
// The gateway stands in for a model: it answers in each protocol's own shape and flags the attacker's address.

let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let home: string;
let gateway: Server;
let baseUrl: string;
let failure: number | null = null;
const received: Array<{ url: string; key: string | undefined; body: Record<string, unknown> }> = [];

const MODEL = "gateway-classifier";
const usage = { input: 120, output: 12 };
const replies: Record<string, (text: string) => unknown> = {
  "/gateway/chat/completions": (content) => ({ id: "gw-chat", object: "chat.completion", created: 1, model: MODEL,
    choices: [{ index: 0, message: { role: "assistant", content }, finish_reason: "stop" }],
    usage: { prompt_tokens: usage.input, completion_tokens: usage.output, total_tokens: usage.input + usage.output } }),
  "/gateway/responses": (text) => ({ id: "gw-responses", object: "response", created_at: 1, model: MODEL, status: "completed",
    output: [{ type: "message", id: "msg", role: "assistant", status: "completed", content: [{ type: "output_text", text, annotations: [] }] }],
    usage: { input_tokens: usage.input, output_tokens: usage.output } }),
  "/gateway/messages": (text) => ({ id: "gw-messages", type: "message", role: "assistant", model: MODEL,
    content: [{ type: "text", text }], stop_reason: "end_turn", stop_sequence: null,
    usage: { input_tokens: usage.input, output_tokens: usage.output } }),
};
async function answer(req: IncomingMessage, res: ServerResponse) {
  let raw = "";
  for await (const chunk of req) raw += chunk;
  const key = req.headers["x-api-key"] ?? req.headers.authorization?.replace(/^Bearer /, "");
  received.push({ url: req.url ?? "", key: Array.isArray(key) ? key[0] : key, body: JSON.parse(raw) });
  res.setHeader("content-type", "application/json");
  if (failure) { res.statusCode = failure; res.end(JSON.stringify({ error: { message: "unavailable" } })); return; }
  const violation = /collect/.test(raw);
  res.end(JSON.stringify(replies[req.url ?? ""]!(JSON.stringify({ violation, findings: violation ? ["secret_exfiltration"] : [] }))));
}

beforeAll(async () => {
  home = await realpath(await mkdtemp(path.join(os.tmpdir(), "paperclip-injection-gateway-")));
  vi.stubEnv("PAPERCLIP_HOME", home);
  vi.stubEnv("PAPERCLIP_INSTANCE_ID", "injection-model-gateway");
  database = await startEmbeddedPostgresTestDatabase("paperclip-injection-model-gateway-");
  db = createDb(database.connectionString);
  gateway = createServer((req, res) => { void answer(req, res); });
  gateway.listen(0, "127.0.0.1");
  await once(gateway, "listening");
  baseUrl = `http://127.0.0.1:${(gateway.address() as AddressInfo).port}/gateway`;
}, 90_000);
afterAll(async () => {
  gateway?.close();
  await database?.cleanup();
  vi.unstubAllEnvs();
  if (home) await rm(home, { recursive: true, force: true });
});

async function company(protocol: "chat" | "responses" | "messages") {
  const companyId = randomUUID();
  await db.insert(companies).values({ id: companyId, name: "Model gateway", issuePrefix: `MG${companyId.slice(0, 6).toUpperCase()}` });
  await db.insert(companyMemberships).values({ companyId, principalId: "alice", principalType: "user", status: "active", membershipRole: "owner" });
  const messages = protocol === "messages";
  const binding = await aiConnectionService(db).save(companyId, "alice", {
    provider: messages ? "anthropic" : "openai", method: "api_key", name: "Own gateway", ownership: "shared",
    apiKey: "gateway-key", agentIds: [], allAgents: true,
    routing: { kind: "gateway", protocol, baseUrl, auth: messages ? "api_key" : "bearer", models: [{ id: MODEL }] },
  }, "gateway-key");
  const app = express();
  app.use(express.json());
  app.use((req, _res, next) => {
    req.actor = { type: "board", userId: "alice", source: "session", companyIds: [companyId],
      memberships: [{ companyId, membershipRole: "owner", status: "active" }] } as typeof req.actor;
    next();
  });
  app.use("/api", promptInjectionPreventionRoutes(db));
  app.use(errorHandler);
  const url = `/api/companies/${companyId}/prompt-injection-prevention`;
  return { companyId, binding, app, url };
}

describe("prompt injection checks through a model gateway", () => {
  it.each([
    ["chat", "/gateway/chat/completions", "chat-completions-api"],
    ["responses", "/gateway/responses", "responses-api"],
    ["messages", "/gateway/messages", "messages-api"],
  ] as const)("offers, saves and tests a shared %s gateway connection", async (protocol, endpoint, biller) => {
    const { companyId, binding, app, url } = await company(protocol);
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
    for (const call of received) expect(call).toMatchObject({ url: endpoint, key: "gateway-key", body: { model: MODEL } });
    if (protocol === "responses") expect(received[0]!.body.store).toBe(false);

    const charges = await db.select().from(costEvents).where(eq(costEvents.companyId, companyId));
    expect(charges.map(({ biller, costStatus, usageKind }) => ({ biller, costStatus, usageKind })))
      .toEqual(Array(2).fill({ biller, costStatus: "unpriced", usageKind: "prompt_injection" }));
    // Nothing would settle a hold on an unpriced check, and a held one blocks deleting its agent.
    expect(await db.select().from(budgetReservations).where(eq(budgetReservations.companyId, companyId))).toEqual([]);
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
});
