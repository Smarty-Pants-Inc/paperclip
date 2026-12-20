import { createServer, type Server } from "node:http";
import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import pino from "pino";
import { authUsers, companies, companyMemberships } from "@paperclipai/db";
import { beforeAll, describe, expect, it } from "vitest";
import { createConnectionManagementHarness } from "./helpers/connection-management-harness.js";
import { httpLogger, logger } from "../middleware/logger.js";
import { secretService } from "../services/secrets.js";

type RelayAttempt = {
  provider: string;
  account: string;
  status: "waiting" | "checking" | "verified" | "failed";
  email?: string;
  inferenceOk: boolean;
  code?: string;
};

type RelayRequestRecord = {
  method: string;
  path: string;
  authorization: string | undefined;
  body: unknown;
};

function startRelayDouble(token: string) {
  const attempts = new Map<string, RelayAttempt>();
  const requests: RelayRequestRecord[] = [];
  let verifyInferenceOk = true;
  let lastAuthorizationUrl = "";
  const server = createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(Buffer.from(chunk));
    const rawBody = Buffer.concat(chunks).toString("utf8");
    let body: unknown = undefined;
    if (rawBody) {
      try { body = JSON.parse(rawBody); } catch { body = rawBody; }
    }
    const url = new URL(req.url ?? "/", "http://127.0.0.1");
    requests.push({
      method: req.method ?? "",
      path: url.pathname,
      authorization: req.headers.authorization,
      body,
    });
    const json = (status: number, value: unknown) => {
      res.statusCode = status;
      res.setHeader("Content-Type", "application/json");
      res.end(JSON.stringify(value));
    };
    if (req.headers.authorization !== `Bearer ${token}`) {
      return json(401, { error: "unauthorized" });
    }
    const start = url.pathname === "/v1/sign-in/attempts" && req.method === "POST";
    if (start) {
      const input = body as { sessionId?: string; provider?: string; account?: string };
      const sessionId = String(input.sessionId ?? "");
      const attempt: RelayAttempt = {
        provider: String(input.provider ?? ""),
        account: String(input.account ?? ""),
        status: "waiting",
        inferenceOk: true,
      };
      attempts.set(sessionId, attempt);
      lastAuthorizationUrl = `https://claude.ai/oauth/authorize?state=relay-state-${randomUUID()}`;
      return json(201, {
        authorizationUrl: lastAuthorizationUrl,
        userCode: "RELAY-USER-CODE",
        expiresAt: new Date(Date.now() + 20 * 60 * 1000).toISOString(),
      });
    }
    const match = url.pathname.match(/^\/v1\/sign-in\/attempts\/([^/]+)(?:\/(code|verify))?$/);
    if (!match) return json(404, { error: "not_found" });
    const sessionId = decodeURIComponent(match[1]!);
    const action = match[2];
    const attempt = attempts.get(sessionId);
    if (!attempt) return json(404, { error: "not_found" });
    if (action === "code" && req.method === "POST") {
      attempt.code = String((body as { code?: string }).code ?? "");
      attempt.status = "checking";
      res.statusCode = 202;
      res.setHeader("Content-Type", "application/json");
      return res.end("{}");
    }
    if (action === "verify" && req.method === "POST") {
      return json(200, {
        inferenceOk: verifyInferenceOk && attempt.inferenceOk,
        ...(attempt.email ? { email: attempt.email } : {}),
      });
    }
    if (req.method === "GET") {
      return json(200, {
        status: attempt.status,
        ...(attempt.email ? { email: attempt.email } : {}),
        inferenceOk: verifyInferenceOk && attempt.inferenceOk,
      });
    }
    return json(405, { error: "method_not_allowed" });
  });
  return {
    attempts,
    requests,
    get lastAuthorizationUrl() { return lastAuthorizationUrl; },
    setVerifyInferenceOk(value: boolean) { verifyInferenceOk = value; },
    async listen(): Promise<string> {
      await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
      const address = server.address();
      if (!address || typeof address === "string") throw new Error("relay double did not bind");
      return `http://127.0.0.1:${address.port}`;
    },
    async close(): Promise<void> {
      await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
    },
  };
}

async function closedLoopbackPort(): Promise<number> {
  const server: Server = createServer();
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("no loopback port");
  const port = address.port;
  await new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve()));
  return port;
}

const ENV_KEYS = [
  "PAPERCLIP_AI_GATEWAY_RELAY_BASE_URL",
  "PAPERCLIP_AI_GATEWAY_RELAY_TOKEN",
  "PAPERCLIP_AI_GATEWAY_RELAY_TOKEN_SECRET_ID",
  "PAPERCLIP_AI_GATEWAY_MANAGEMENT_KEY",
  "PAPERCLIP_GATEWAY_MANAGEMENT_KEY",
  "PAPERCLIP_AI_GATEWAY_ALLOWED_ACCOUNTS",
] as const;

function snapshotEnv(): Partial<Record<(typeof ENV_KEYS)[number], string>> {
  const saved: Partial<Record<(typeof ENV_KEYS)[number], string>> = {};
  for (const key of ENV_KEYS) {
    if (process.env[key] !== undefined) saved[key] = process.env[key];
  }
  return saved;
}

function restoreEnv(saved: Partial<Record<(typeof ENV_KEYS)[number], string>>): void {
  for (const key of ENV_KEYS) {
    if (saved[key] === undefined) delete process.env[key];
    else process.env[key] = saved[key];
  }
}

function captureServerLogs() {
  const lines: string[] = [];
  const streamSym = pino.symbols.streamSym as unknown as keyof typeof logger;
  const targets = new Set<Record<PropertyKey, unknown>>();
  targets.add(logger as unknown as Record<PropertyKey, unknown>);
  const httpAny = httpLogger as unknown as Record<PropertyKey, unknown> & { logger?: Record<PropertyKey, unknown> };
  targets.add(httpAny);
  if (httpAny.logger) targets.add(httpAny.logger);
  const saved = [...targets].map((target) => ({ target, stream: target[streamSym as symbol] }));
  for (const { target } of saved) {
    target[streamSym as symbol] = { write: (line: string) => { lines.push(line); } };
  }
  return {
    lines,
    restore() {
      for (const { target, stream } of saved) target[streamSym as symbol] = stream;
    },
  };
}

describe("AI connection gateway sign-in attempts", () => {
  const harness = createConnectionManagementHarness(() => null);
  let server: typeof harness.server;

  beforeAll(() => {
    server = harness.server;
  });

  async function fixture() {
    const companyId = randomUUID();
    const userId = randomUUID();
    const now = new Date();
    await server.db.insert(companies).values({
      id: companyId,
      name: "Gateway sign-in fixture",
      issuePrefix: `G${companyId.replaceAll("-", "").slice(0, 8)}`,
    });
    await server.db.insert(authUsers).values({
      id: userId,
      name: "Gateway sign-in user",
      email: `${userId}@fixture.invalid`,
      emailVerified: true,
      createdAt: now,
      updatedAt: now,
    });
    await server.db.insert(companyMemberships).values({
      companyId,
      principalType: "user",
      principalId: userId,
      status: "active",
      membershipRole: "operator",
    });
    const cookie = await server.humanSession(userId);
    return { companyId, userId, cookie };
  }

  async function humanRequest(
    f: { companyId: string; userId: string; cookie: string },
    method: string,
    path: string,
    body?: unknown,
  ) {
    const response = await fetch(`${server.apiUrl}/api${path}`, {
      method,
      headers: {
        cookie: f.cookie,
        origin: server.apiUrl,
        ...(body === undefined ? {} : { "Content-Type": "application/json" }),
      },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
    const text = await response.text();
    let parsed: unknown = null;
    try { parsed = text ? JSON.parse(text) : null; } catch { parsed = text; }
    return { status: response.status, body: parsed as any, text };
  }

  function configureRelay(
    companyId: string,
    relayBaseUrl: string,
    token: string,
    extra: Record<string, string> = {},
  ) {
    process.env.PAPERCLIP_AI_GATEWAY_RELAY_BASE_URL = relayBaseUrl;
    process.env.PAPERCLIP_AI_GATEWAY_RELAY_TOKEN = token;
    process.env.PAPERCLIP_AI_GATEWAY_ALLOWED_ACCOUNTS = JSON.stringify({ [companyId]: ["dev01", "dev02"] });
    for (const [key, value] of Object.entries(extra)) process.env[key] = value;
    return token;
  }

  it("ships dark and becomes available only with a relay base URL and a distinct narrow token", async () => {
    const saved = snapshotEnv();
    try {
      for (const key of ENV_KEYS) delete process.env[key];
      const f = await fixture();
      const path = `/companies/${f.companyId}/ai-connections/gateway/availability`;
      expect(await humanRequest(f, "GET", path)).toMatchObject({ status: 200, body: { available: false } });

      process.env.PAPERCLIP_AI_GATEWAY_RELAY_BASE_URL = "http://127.0.0.1:49999";
      expect(await humanRequest(f, "GET", path)).toMatchObject({ status: 200, body: { available: false } });

      const managementKey = `gateway-management-key-${randomUUID()}`;
      process.env.PAPERCLIP_AI_GATEWAY_MANAGEMENT_KEY = managementKey;
      expect(await humanRequest(f, "GET", path)).toMatchObject({ status: 200, body: { available: false } });
      process.env.PAPERCLIP_AI_GATEWAY_RELAY_TOKEN = managementKey;
      expect(await humanRequest(f, "GET", path)).toMatchObject({ status: 200, body: { available: false } });

      process.env.PAPERCLIP_AI_GATEWAY_RELAY_TOKEN = `narrow-token-${randomUUID()}`;
      expect(await humanRequest(f, "GET", path)).toMatchObject({ status: 200, body: { available: true } });

      delete process.env.PAPERCLIP_AI_GATEWAY_RELAY_BASE_URL;
      expect(await humanRequest(f, "GET", path)).toMatchObject({ status: 200, body: { available: false } });
    } finally {
      restoreEnv(saved);
    }
  }, 90_000);

  it("reads the narrow relay token from a company secret reference", async () => {
    const saved = snapshotEnv();
    const token = `secret-relay-token-${randomUUID()}`;
    const relay = startRelayDouble(token);
    try {
      const relayUrl = await relay.listen();
      const f = await fixture();
      const secret = await secretService(server.db).create(f.companyId, {
        name: "Gateway relay narrow token",
        key: "AI_GATEWAY_RELAY_TOKEN",
        provider: "local_encrypted",
        value: token,
      });
      process.env.PAPERCLIP_AI_GATEWAY_RELAY_BASE_URL = relayUrl;
      process.env.PAPERCLIP_AI_GATEWAY_RELAY_TOKEN_SECRET_ID = secret.id;
      process.env.PAPERCLIP_AI_GATEWAY_ALLOWED_ACCOUNTS = JSON.stringify({ [f.companyId]: ["dev01"] });
      const availability = await humanRequest(f, "GET", `/companies/${f.companyId}/ai-connections/gateway/availability`);
      expect(availability.status, availability.text).toBe(200);
      expect(availability.body).toEqual({ available: true });
      const started = await humanRequest(f, "POST", `/companies/${f.companyId}/ai-connections/gateway/attempts`, {
        provider: "anthropic",
        account: "dev01",
      });
      expect(started.status, started.text).toBe(201);
      expect(relay.requests.every((request) => request.authorization === `Bearer ${token}`)).toBe(true);
    } finally {
      await relay.close();
      restoreEnv(saved);
    }
  }, 90_000);

  it("refuses invalid or unlisted dev accounts without echoing the input", async () => {
    const saved = snapshotEnv();
    const token = `narrow-relay-token-${randomUUID()}`;
    const relay = startRelayDouble(token);
    try {
      const relayUrl = await relay.listen();
      const f = await fixture();
      configureRelay(f.companyId, relayUrl, token);
      const path = `/companies/${f.companyId}/ai-connections/gateway/attempts`;
      for (const account of ["dev03", "dev99", "admin01", "dev7", "dev01;drop", "DEV01"]) {
        const response = await humanRequest(f, "POST", path, { provider: "anthropic", account });
        expect(response.status, `${account}: ${response.text}`).toBe(400);
        expect(response.text).not.toContain(account);
      }
      expect(relay.requests).toHaveLength(0);
    } finally {
      await relay.close();
      restoreEnv(saved);
    }
  }, 90_000);

  it("verifies a Claude link + code only after matching email and a passing relay inference check", async () => {
    const saved = snapshotEnv();
    const token = `narrow-relay-token-${randomUUID()}`;
    const liveRelay = startRelayDouble(token);
    try {
      const liveUrl = await liveRelay.listen();
      const f = await fixture();
      configureRelay(f.companyId, liveUrl, token);
      try {
        const started = await humanRequest(f, "POST", `/companies/${f.companyId}/ai-connections/gateway/attempts`, {
          provider: "anthropic",
          account: "dev01",
        });
        expect(started.status, started.text).toBe(201);
        expect(started.body).toMatchObject({
          authorizationUrl: liveRelay.lastAuthorizationUrl,
          userCode: "RELAY-USER-CODE",
        });
        expect(typeof started.body.sessionId).toBe("string");
        expect(new Date(started.body.expiresAt).getTime()).toBeGreaterThan(Date.now());

        const fakeCode = `FAKE-CODE-${randomUUID()}`;
        const submitted = await humanRequest(
          f,
          "POST",
          `/companies/${f.companyId}/ai-connections/gateway/attempts/${started.body.sessionId}/code`,
          { code: fakeCode },
        );
        expect(submitted.status, submitted.text).toBe(202);
        const relayAttempt = liveRelay.attempts.get(started.body.sessionId)!;
        expect(relayAttempt.code).toBe(fakeCode);
        expect(liveRelay.requests.every((request) => request.authorization === `Bearer ${token}`)).toBe(true);

        const checking = await humanRequest(
          f,
          "GET",
          `/companies/${f.companyId}/ai-connections/gateway/attempts/${started.body.sessionId}`,
        );
        expect(checking.status, checking.text).toBe(200);
        expect(checking.body).toMatchObject({ status: "checking" });

        const openaiStart = await humanRequest(f, "POST", `/companies/${f.companyId}/ai-connections/gateway/attempts`, {
          provider: "openai",
          account: "dev02",
        });
        expect(openaiStart.status, openaiStart.text).toBe(201);
        const openaiCode = await humanRequest(
          f,
          "POST",
          `/companies/${f.companyId}/ai-connections/gateway/attempts/${openaiStart.body.sessionId}/code`,
          { code: "NOT-FOR-OPENAI" },
        );
        expect(openaiCode.status, openaiCode.text).toBe(400);
        expect(openaiCode.text).not.toContain("NOT-FOR-OPENAI");

        relayAttempt.status = "verified";
        relayAttempt.email = "dev01@example.invalid";
        const verified = await humanRequest(
          f,
          "GET",
          `/companies/${f.companyId}/ai-connections/gateway/attempts/${started.body.sessionId}`,
        );
        expect(verified.status, verified.text).toBe(200);
        expect(verified.body).toMatchObject({
          status: "verified",
          email: "dev01@example.invalid",
          emailMatches: true,
          inferenceOk: true,
        });
        expect(liveRelay.requests.some((request) =>
          request.method === "POST" && request.path.endsWith("/verify"))).toBe(true);
      } finally {
        await liveRelay.close();
      }
    } finally {
      restoreEnv(saved);
    }
  }, 90_000);

  it("fails cleanly when the relay email belongs to another account", async () => {
    const saved = snapshotEnv();
    const token = `narrow-relay-token-${randomUUID()}`;
    const relay = startRelayDouble(token);
    try {
      const relayUrl = await relay.listen();
      const f = await fixture();
      configureRelay(f.companyId, relayUrl, token);
      const started = await humanRequest(f, "POST", `/companies/${f.companyId}/ai-connections/gateway/attempts`, {
        provider: "anthropic",
        account: "dev01",
      });
      expect(started.status, started.text).toBe(201);
      const assignment = relay.attempts.get(started.body.sessionId)!;
      assignment.status = "verified";
      assignment.email = "dev02@example.invalid";
      const status = await humanRequest(
        f,
        "GET",
        `/companies/${f.companyId}/ai-connections/gateway/attempts/${started.body.sessionId}`,
      );
      expect(status.status, status.text).toBe(200);
      expect(status.body).toMatchObject({
        status: "failed",
        email: "dev02@example.invalid",
        emailMatches: false,
        error: "email_mismatch",
      });
      expect(relay.requests.some((request) => request.path.endsWith("/verify"))).toBe(false);
    } finally {
      await relay.close();
      restoreEnv(saved);
    }
  }, 90_000);

  it("fails cleanly when inference through the relay does not pass", async () => {
    const saved = snapshotEnv();
    const token = `narrow-relay-token-${randomUUID()}`;
    const relay = startRelayDouble(token);
    try {
      const relayUrl = await relay.listen();
      const f = await fixture();
      configureRelay(f.companyId, relayUrl, token);
      const started = await humanRequest(f, "POST", `/companies/${f.companyId}/ai-connections/gateway/attempts`, {
        provider: "anthropic",
        account: "dev01",
      });
      expect(started.status, started.text).toBe(201);
      const assignment = relay.attempts.get(started.body.sessionId)!;
      assignment.status = "verified";
      assignment.email = "dev01@example.invalid";
      relay.setVerifyInferenceOk(false);
      const status = await humanRequest(
        f,
        "GET",
        `/companies/${f.companyId}/ai-connections/gateway/attempts/${started.body.sessionId}`,
      );
      expect(status.status, status.text).toBe(200);
      expect(status.body).toMatchObject({
        status: "failed",
        email: "dev01@example.invalid",
        emailMatches: true,
        inferenceOk: false,
        error: "inference_failed",
      });
    } finally {
      await relay.close();
      restoreEnv(saved);
    }
  }, 90_000);

  it("fails a waiting attempt cleanly when the relay goes away", async () => {
    const saved = snapshotEnv();
    const token = `narrow-relay-token-${randomUUID()}`;
    const relay = startRelayDouble(token);
    try {
      const relayUrl = await relay.listen();
      const f = await fixture();
      configureRelay(f.companyId, relayUrl, token);
      const started = await humanRequest(f, "POST", `/companies/${f.companyId}/ai-connections/gateway/attempts`, {
        provider: "openai",
        account: "dev02",
      });
      expect(started.status, started.text).toBe(201);
      const offlinePort = await closedLoopbackPort();
      process.env.PAPERCLIP_AI_GATEWAY_RELAY_BASE_URL = `http://127.0.0.1:${offlinePort}`;
      const status = await humanRequest(
        f,
        "GET",
        `/companies/${f.companyId}/ai-connections/gateway/attempts/${started.body.sessionId}`,
      );
      expect(status.status, status.text).toBe(200);
      expect(status.body).toMatchObject({ status: "failed", error: "gateway_relay_unavailable" });
    } finally {
      await relay.close();
      restoreEnv(saved);
    }
  }, 90_000);

  it("cancels a waiting attempt and reports it as cancelled without calling the relay", async () => {
    const saved = snapshotEnv();
    const token = `narrow-relay-token-${randomUUID()}`;
    const relay = startRelayDouble(token);
    try {
      const relayUrl = await relay.listen();
      const f = await fixture();
      configureRelay(f.companyId, relayUrl, token);
      const started = await humanRequest(f, "POST", `/companies/${f.companyId}/ai-connections/gateway/attempts`, {
        provider: "anthropic",
        account: "dev01",
      });
      expect(started.status, started.text).toBe(201);
      const cancelled = await humanRequest(
        f,
        "DELETE",
        `/companies/${f.companyId}/ai-connections/gateway/attempts/${started.body.sessionId}`,
      );
      expect(cancelled.status, cancelled.text).toBe(200);
      expect(cancelled.body).toMatchObject({ ok: true });
      const requestCount = relay.requests.length;
      const status = await humanRequest(
        f,
        "GET",
        `/companies/${f.companyId}/ai-connections/gateway/attempts/${started.body.sessionId}`,
      );
      expect(status.status, status.text).toBe(200);
      expect(status.body).toMatchObject({ status: "failed", error: "cancelled" });
      expect(relay.requests).toHaveLength(requestCount);
    } finally {
      await relay.close();
      restoreEnv(saved);
    }
  }, 90_000);

  it("never writes the code or authorization link to server logs or any PostgreSQL table", async () => {
    const saved = snapshotEnv();
    const token = `narrow-relay-token-${randomUUID()}`;
    const relay = startRelayDouble(token);
    const capture = captureServerLogs();
    try {
      const relayUrl = await relay.listen();
      const f = await fixture();
      configureRelay(f.companyId, relayUrl, token);
      const started = await humanRequest(f, "POST", `/companies/${f.companyId}/ai-connections/gateway/attempts`, {
        provider: "anthropic",
        account: "dev01",
      });
      expect(started.status, started.text).toBe(201);
      const authorizationUrl = String(started.body.authorizationUrl);
      const fakeCode = `NEVER-LOG-CODE-${randomUUID()}`;
      const submitted = await humanRequest(
        f,
        "POST",
        `/companies/${f.companyId}/ai-connections/gateway/attempts/${started.body.sessionId}/code`,
        { code: fakeCode },
      );
      expect(submitted.status, submitted.text).toBe(202);
      // Error paths must not echo secrets either.
      const malformed = await humanRequest(
        f,
        "POST",
        `/companies/${f.companyId}/ai-connections/gateway/attempts/${started.body.sessionId}/code`,
        { code: `bad code ${fakeCode}` },
      );
      expect(malformed.status, malformed.text).toBe(400);
      expect(malformed.text).not.toContain(fakeCode);
      expect(started.text).not.toContain(fakeCode);
      const assignment = relay.attempts.get(started.body.sessionId)!;
      assignment.status = "verified";
      assignment.email = "dev01@example.invalid";
      const verified = await humanRequest(
        f,
        "GET",
        `/companies/${f.companyId}/ai-connections/gateway/attempts/${started.body.sessionId}`,
      );
      expect(verified.status, verified.text).toBe(200);
      expect(verified.body).toMatchObject({ status: "verified" });

      // The test server's own request and error logs.
      const logText = capture.lines.join("\n");
      expect(capture.lines.length).toBeGreaterThan(0);
      expect(logText.includes(fakeCode)).toBe(false);
      expect(logText.includes(authorizationUrl)).toBe(false);
      expect(logText.includes("relay-state-")).toBe(false);

      // Every public PostgreSQL table, including activity_log and run events.
      const tableRows = await server.db.execute(sql`
        SELECT table_name FROM information_schema.tables
        WHERE table_schema = 'public' AND table_type = 'BASE TABLE'
        ORDER BY table_name
      `) as unknown as Array<{ table_name: string }>;
      expect(Array.isArray(tableRows)).toBe(true);
      expect(tableRows.length).toBeGreaterThan(20);
      let mentions = 0;
      for (const marker of [fakeCode, authorizationUrl]) {
        for (const { table_name } of tableRows) {
          if (!/^[a-z0-9_]+$/.test(table_name)) throw new Error(`unexpected table name ${table_name}`);
          const hits = await server.db.execute(sql`
            SELECT count(*)::int AS hits FROM ${sql.identifier(table_name)} AS t
            WHERE strpos(row_to_json(t)::text, ${marker}) > 0
          `) as unknown as Array<{ hits: number }>;
          mentions += Number(hits[0]?.hits ?? 0);
        }
      }
      expect(mentions).toBe(0);
    } finally {
      capture.restore();
      await relay.close();
      restoreEnv(saved);
    }
  }, 90_000);
});
