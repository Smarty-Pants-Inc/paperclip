import { createServer, type Server } from "node:http";
import { randomBytes, randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import pino from "pino";
import { aiGatewaySignInAttempts, authUsers, companies, companyMemberships } from "@paperclipai/db";
import { beforeAll, describe, expect, it } from "vitest";
import { createConnectionManagementHarness } from "./helpers/connection-management-harness.js";
import { httpLogger, logger } from "../middleware/logger.js";
import { secretService } from "../services/secrets.js";

type RelayState = "pending" | "exchanging" | "saved" | "mismatch" | "error" | "expired";

type RelayAttempt = {
  attemptId: string;
  provider: "claude" | "codex";
  expectEmail: string;
  state: RelayState;
  expiresAt: number;
  submitted: boolean;
  code?: string;
  savedEmail?: string;
  credentialName?: string;
  errorCode?: string;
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
  const verifyCalls: string[] = [];
  let verifyVerdict: "pass" | "fail" = "pass";
  let nextExpiresAt: string | null = null;
  let lastLink = "";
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
    const empty = (status: number) => {
      res.statusCode = status;
      res.setHeader("Content-Length", "0");
      res.end();
    };
    if (req.headers.authorization !== `Bearer ${token}`) {
      return json(401, { error: "unauthorized", message: "missing or invalid bearer token" });
    }
    const isExpired = (attempt: RelayAttempt) => Date.now() >= attempt.expiresAt;
    const expireIfDue = (attempt: RelayAttempt) => {
      if (isExpired(attempt) && attempt.state !== "expired") attempt.state = "expired";
      return attempt.state === "expired";
    };

    if (url.pathname === "/signin/v1/attempts" && req.method === "POST") {
      const input = body as { provider?: unknown; expect_email?: unknown };
      const provider = typeof input?.provider === "string" ? input.provider : "";
      const expectEmail = typeof input?.expect_email === "string" ? input.expect_email.trim() : "";
      if ((provider !== "claude" && provider !== "codex") || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(expectEmail)) {
        return json(400, { error: "bad_request", message: "provider and expect_email are required" });
      }
      for (const attempt of attempts.values()) {
        if (
          attempt.expectEmail.toLowerCase() === expectEmail.toLowerCase() &&
          (attempt.state === "pending" || attempt.state === "exchanging") &&
          !expireIfDue(attempt)
        ) {
          return json(409, { error: "conflict", message: "an attempt is already pending for this email" });
        }
      }
      const attemptId = randomBytes(18).toString("base64url");
      const expiresAt = nextExpiresAt ?? new Date(Date.now() + 20 * 60 * 1000).toISOString();
      nextExpiresAt = null;
      const attempt: RelayAttempt = {
        attemptId,
        provider,
        expectEmail,
        state: "pending",
        expiresAt: new Date(expiresAt).getTime(),
        submitted: false,
      };
      attempts.set(attemptId, attempt);
      lastLink = provider === "claude"
        ? `https://claude.ai/oauth/authorize?state=relay-state-${randomUUID()}`
        : `https://auth.openai.com/oauth/authorize?state=relay-state-${randomUUID()}`;
      return json(201, {
        attempt_id: attemptId,
        provider,
        expires_at: expiresAt,
        link: lastLink,
      });
    }

    const codeMatch = url.pathname.match(/^\/signin\/v1\/attempts\/([^/]+)\/code$/);
    if (method(codeMatch) && req.method === "POST") {
      const attemptId = decodeURIComponent(codeMatch![1]!);
      const attempt = attempts.get(attemptId);
      if (!attempt) return json(404, { error: "not_found", message: "unknown attempt" });
      const rawCode = (body as { code?: unknown })?.code;
      if (typeof rawCode !== "string" || !rawCode.trim()) {
        return json(400, { error: "bad_request", message: "code is required" });
      }
      if (expireIfDue(attempt)) {
        return json(410, { error: "expired", message: "attempt has expired" });
      }
      if (attempt.submitted || attempt.state !== "pending") {
        return json(409, { error: "conflict", message: "attempt already submitted" });
      }
      attempt.submitted = true;
      attempt.code = rawCode;
      attempt.state = "exchanging";
      return json(202, { state: "exchanging" });
    }

    const verifyMatch = url.pathname.match(/^\/signin\/v1\/attempts\/([^/]+)\/verify$/);
    if (method(verifyMatch) && req.method === "POST") {
      const attemptId = decodeURIComponent(verifyMatch![1]!);
      const attempt = attempts.get(attemptId);
      if (!attempt) return json(404, { error: "not_found", message: "unknown attempt" });
      if (expireIfDue(attempt)) {
        return json(410, { error: "expired", message: "attempt has expired" });
      }
      if (attempt.state !== "saved") {
        return json(409, { error: "conflict", message: "attempt is not saved" });
      }
      verifyCalls.push(attemptId);
      return json(200, {
        verdict: verifyVerdict,
        model: attempt.provider === "claude" ? "claude-sonnet-4-5" : "gpt-5",
        http_status: verifyVerdict === "pass" ? 200 : 502,
      });
    }

    const itemMatch = url.pathname.match(/^\/signin\/v1\/attempts\/([^/]+)$/);
    if (method(itemMatch)) {
      const attemptId = decodeURIComponent(itemMatch![1]!);
      const attempt = attempts.get(attemptId);
      if (req.method === "DELETE") {
        if (!attempt) return json(404, { error: "not_found", message: "unknown attempt" });
        attempts.delete(attemptId);
        return empty(204);
      }
      if (req.method === "GET") {
        if (!attempt) return json(404, { error: "not_found", message: "unknown attempt" });
        expireIfDue(attempt);
        if (attempt.state === "pending") return json(200, { state: "pending" });
        if (attempt.state === "exchanging") return json(200, { state: "exchanging" });
        if (attempt.state === "saved") {
          return json(200, {
            state: "saved",
            ...(attempt.savedEmail ? { saved_email: attempt.savedEmail } : {}),
            ...(attempt.credentialName ? { credential_name: attempt.credentialName } : {}),
          });
        }
        if (attempt.state === "mismatch") {
          return json(200, {
            state: "mismatch",
            ...(attempt.errorCode ? { error_code: attempt.errorCode } : {}),
          });
        }
        if (attempt.state === "error") {
          return json(200, {
            state: "error",
            ...(attempt.errorCode ? { error_code: attempt.errorCode } : {}),
          });
        }
        return json(200, { state: "expired" });
      }
    }

    return json(404, { error: "not_found", message: "not found" });
  });
  return {
    attempts,
    requests,
    verifyCalls,
    get lastLink() { return lastLink; },
    setVerifyVerdict(value: "pass" | "fail") { verifyVerdict = value; },
    setNextExpiresAt(value: string | null) { nextExpiresAt = value; },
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

function method(match: RegExpMatchArray | null): boolean {
  return match !== null;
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
  "PAPERCLIP_AI_GATEWAY_EMAIL_DOMAIN",
  "PAPERCLIP_AI_GATEWAY_EXPECT_EMAIL_DOMAIN",
  "PAPERCLIP_AI_GATEWAY_DOMAIN",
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
    methodName: string,
    path: string,
    body?: unknown,
  ) {
    const response = await fetch(`${server.apiUrl}/api${path}`, {
      method: methodName,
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
    process.env.PAPERCLIP_AI_GATEWAY_EMAIL_DOMAIN = "example.invalid";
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

  it("reads the narrow relay token from a company secret reference and sends no client session id", async () => {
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
      configureRelay(f.companyId, relayUrl, token);
      process.env.PAPERCLIP_AI_GATEWAY_RELAY_TOKEN_SECRET_ID = secret.id;
      delete process.env.PAPERCLIP_AI_GATEWAY_RELAY_TOKEN;
      const availability = await humanRequest(f, "GET", `/companies/${f.companyId}/ai-connections/gateway/availability`);
      expect(availability.status, availability.text).toBe(200);
      expect(availability.body).toEqual({ available: true });
      const started = await humanRequest(f, "POST", `/companies/${f.companyId}/ai-connections/gateway/attempts`, {
        provider: "anthropic",
        account: "dev01",
      });
      expect(started.status, started.text).toBe(201);
      expect(relay.requests.every((request) => request.authorization === `Bearer ${token}`)).toBe(true);
      const startRequest = relay.requests.find((request) =>
        request.method === "POST" && request.path === "/signin/v1/attempts");
      expect(startRequest?.body).toEqual({
        provider: "claude",
        expect_email: "dev01@example.invalid",
      });
      expect((startRequest?.body as Record<string, unknown>)).not.toHaveProperty("sessionId");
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

  it("verifies a Claude link + code once after a matching saved email and passing relay inference", async () => {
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
      expect(started.body).toMatchObject({ authorizationUrl: relay.lastLink });
      expect(started.body).not.toHaveProperty("userCode");
      expect(typeof started.body.sessionId).toBe("string");
      expect(relay.attempts.has(started.body.sessionId)).toBe(true);
      expect(new Date(started.body.expiresAt).getTime()).toBeGreaterThan(Date.now());

      const fakeCode = `FAKE-CODE-${randomUUID()}`;
      const submitted = await humanRequest(
        f,
        "POST",
        `/companies/${f.companyId}/ai-connections/gateway/attempts/${started.body.sessionId}/code`,
        { code: fakeCode },
      );
      expect(submitted.status, submitted.text).toBe(202);
      const relayAttempt = relay.attempts.get(started.body.sessionId)!;
      expect(relayAttempt.code).toBe(fakeCode);
      const codeRequest = relay.requests.find((request) =>
        request.method === "POST" && request.path === `/signin/v1/attempts/${started.body.sessionId}/code`);
      expect(codeRequest?.body).toEqual({ code: fakeCode });
      expect(relay.requests.every((request) => request.authorization === `Bearer ${token}`)).toBe(true);

      const checking = await humanRequest(
        f,
        "GET",
        `/companies/${f.companyId}/ai-connections/gateway/attempts/${started.body.sessionId}`,
      );
      expect(checking.status, checking.text).toBe(200);
      expect(checking.body).toMatchObject({ status: "checking" });

      relayAttempt.state = "saved";
      relayAttempt.savedEmail = "dev01@example.invalid";
      relayAttempt.credentialName = "gateway-claude-dev01";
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
      expect(relay.verifyCalls).toHaveLength(1);
      expect(relay.requests.some((request) =>
        request.method === "POST" && request.path === `/signin/v1/attempts/${started.body.sessionId}/verify`)).toBe(true);

      const again = await humanRequest(
        f,
        "GET",
        `/companies/${f.companyId}/ai-connections/gateway/attempts/${started.body.sessionId}`,
      );
      expect(again.body).toMatchObject({ status: "verified" });
      expect(relay.verifyCalls).toHaveLength(1);
    } finally {
      await relay.close();
      restoreEnv(saved);
    }
  }, 90_000);

  it("accepts the code POST for Codex as a link flow with no userCode", async () => {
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
      expect(started.body).toMatchObject({ authorizationUrl: relay.lastLink });
      expect(started.body).not.toHaveProperty("userCode");
      const startRequest = relay.requests.find((request) =>
        request.method === "POST" && request.path === "/signin/v1/attempts");
      expect(startRequest?.body).toEqual({
        provider: "codex",
        expect_email: "dev02@example.invalid",
      });
      const codexCode = `CODEX-CODE-${randomUUID()}`;
      const submitted = await humanRequest(
        f,
        "POST",
        `/companies/${f.companyId}/ai-connections/gateway/attempts/${started.body.sessionId}/code`,
        { code: codexCode },
      );
      expect(submitted.status, submitted.text).toBe(202);
      const relayAttempt = relay.attempts.get(started.body.sessionId)!;
      expect(relayAttempt.code).toBe(codexCode);
      relayAttempt.state = "saved";
      relayAttempt.savedEmail = "dev02@example.invalid";
      relayAttempt.credentialName = "gateway-codex-dev02";
      const verified = await humanRequest(
        f,
        "GET",
        `/companies/${f.companyId}/ai-connections/gateway/attempts/${started.body.sessionId}`,
      );
      expect(verified.status, verified.text).toBe(200);
      expect(verified.body).toMatchObject({
        status: "verified",
        email: "dev02@example.invalid",
        emailMatches: true,
        inferenceOk: true,
      });
    } finally {
      await relay.close();
      restoreEnv(saved);
    }
  }, 90_000);

  it("returns HTTP 409 attempt_pending on a relay conflict and releases the relay with cancel", async () => {
    const saved = snapshotEnv();
    const token = `narrow-relay-token-${randomUUID()}`;
    const relay = startRelayDouble(token);
    try {
      const relayUrl = await relay.listen();
      const f = await fixture();
      configureRelay(f.companyId, relayUrl, token);
      const path = `/companies/${f.companyId}/ai-connections/gateway/attempts`;
      const first = await humanRequest(f, "POST", path, { provider: "anthropic", account: "dev01" });
      expect(first.status, first.text).toBe(201);
      const second = await humanRequest(f, "POST", path, { provider: "openai", account: "dev01" });
      expect(second.status, second.text).toBe(409);
      expect(second.body).toMatchObject({ error: "attempt_pending", code: "attempt_pending" });

      const cancelled = await humanRequest(
        f,
        "DELETE",
        `/companies/${f.companyId}/ai-connections/gateway/attempts/${first.body.sessionId}`,
      );
      expect(cancelled.status, cancelled.text).toBe(200);
      expect(cancelled.body).toMatchObject({ ok: true });
      expect(relay.requests.some((request) =>
        request.method === "DELETE" && request.path === `/signin/v1/attempts/${first.body.sessionId}`)).toBe(true);
      expect(relay.attempts.has(first.body.sessionId)).toBe(false);

      const afterCancel = await humanRequest(f, "POST", path, { provider: "openai", account: "dev01" });
      expect(afterCancel.status, afterCancel.text).toBe(201);
    } finally {
      await relay.close();
      restoreEnv(saved);
    }
  }, 90_000);

  it("maps an expired attempt and a code submit after expiry to named 410 expired", async () => {
    const saved = snapshotEnv();
    const token = `narrow-relay-token-${randomUUID()}`;
    const relay = startRelayDouble(token);
    try {
      const relayUrl = await relay.listen();
      const f = await fixture();
      configureRelay(f.companyId, relayUrl, token);
      relay.setNextExpiresAt(new Date(Date.now() - 1000).toISOString());
      const started = await humanRequest(f, "POST", `/companies/${f.companyId}/ai-connections/gateway/attempts`, {
        provider: "anthropic",
        account: "dev01",
      });
      expect(started.status, started.text).toBe(201);
      const code = await humanRequest(
        f,
        "POST",
        `/companies/${f.companyId}/ai-connections/gateway/attempts/${started.body.sessionId}/code`,
        { code: `EXPIRED-CODE-${randomUUID()}` },
      );
      expect(code.status, code.text).toBe(410);
      expect(code.body).toMatchObject({ error: "expired", code: "expired" });
      const status = await humanRequest(
        f,
        "GET",
        `/companies/${f.companyId}/ai-connections/gateway/attempts/${started.body.sessionId}`,
      );
      expect(status.status, status.text).toBe(200);
      expect(status.body).toMatchObject({ status: "failed", error: "expired" });

      const secondStart = await humanRequest(f, "POST", `/companies/${f.companyId}/ai-connections/gateway/attempts`, {
        provider: "anthropic",
        account: "dev01",
      });
      expect(secondStart.status, secondStart.text).toBe(201);
      const secondAttempt = relay.attempts.get(secondStart.body.sessionId)!;
      secondAttempt.state = "expired";
      const expiredStatus = await humanRequest(
        f,
        "GET",
        `/companies/${f.companyId}/ai-connections/gateway/attempts/${secondStart.body.sessionId}`,
      );
      expect(expiredStatus.status, expiredStatus.text).toBe(200);
      expect(expiredStatus.body).toMatchObject({ status: "failed", error: "expired" });
    } finally {
      await relay.close();
      restoreEnv(saved);
    }
  }, 90_000);

  it("fails a mismatch with emailMatches false, no email, and stores no email", async () => {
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
      const attempt = relay.attempts.get(started.body.sessionId)!;
      attempt.state = "mismatch";
      attempt.savedEmail = "dev02@example.invalid";
      attempt.errorCode = "email_mismatch";
      const status = await humanRequest(
        f,
        "GET",
        `/companies/${f.companyId}/ai-connections/gateway/attempts/${started.body.sessionId}`,
      );
      expect(status.status, status.text).toBe(200);
      expect(status.body).toMatchObject({
        status: "failed",
        emailMatches: false,
        error: "email_mismatch",
      });
      expect(status.body).not.toHaveProperty("email");
      expect(status.text).not.toContain("dev02@example.invalid");
      expect(relay.verifyCalls).toHaveLength(0);
      const [row] = await server.db
        .select()
        .from(aiGatewaySignInAttempts)
        .where(eq(aiGatewaySignInAttempts.id, started.body.sessionId));
      expect(row?.email ?? null).toBeNull();
      expect(row?.emailMatches).toBe(false);
    } finally {
      await relay.close();
      restoreEnv(saved);
    }
  }, 90_000);

  it("fails a saved email with a mismatching saved_email before verify", async () => {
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
      const attempt = relay.attempts.get(started.body.sessionId)!;
      attempt.state = "saved";
      attempt.savedEmail = "dev02@example.invalid";
      attempt.credentialName = "wrong-credential";
      const status = await humanRequest(
        f,
        "GET",
        `/companies/${f.companyId}/ai-connections/gateway/attempts/${started.body.sessionId}`,
      );
      expect(status.status, status.text).toBe(200);
      expect(status.body).toMatchObject({
        status: "failed",
        emailMatches: false,
        error: "email_mismatch",
      });
      expect(status.body).not.toHaveProperty("email");
      expect(relay.verifyCalls).toHaveLength(0);
    } finally {
      await relay.close();
      restoreEnv(saved);
    }
  }, 90_000);

  it("fails cleanly when inference through the relay verdict is fail", async () => {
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
      const attempt = relay.attempts.get(started.body.sessionId)!;
      attempt.state = "saved";
      attempt.savedEmail = "dev01@example.invalid";
      attempt.credentialName = "gateway-claude-dev01";
      relay.setVerifyVerdict("fail");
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
      expect(relay.verifyCalls).toHaveLength(1);
      const again = await humanRequest(
        f,
        "GET",
        `/companies/${f.companyId}/ai-connections/gateway/attempts/${started.body.sessionId}`,
      );
      expect(again.body).toMatchObject({ status: "failed", error: "inference_failed" });
      expect(relay.verifyCalls).toHaveLength(1);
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

  it("cancels a waiting attempt through the relay DELETE and reports cancelled", async () => {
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
      expect(relay.requests.filter((request) =>
        request.method === "DELETE" && request.path === `/signin/v1/attempts/${started.body.sessionId}`)).toHaveLength(1);
      const status = await humanRequest(
        f,
        "GET",
        `/companies/${f.companyId}/ai-connections/gateway/attempts/${started.body.sessionId}`,
      );
      expect(status.status, status.text).toBe(200);
      expect(status.body).toMatchObject({ status: "failed", error: "cancelled" });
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
      assignment.state = "saved";
      assignment.savedEmail = "dev01@example.invalid";
      assignment.credentialName = "gateway-claude-dev01";
      const verified = await humanRequest(
        f,
        "GET",
        `/companies/${f.companyId}/ai-connections/gateway/attempts/${started.body.sessionId}`,
      );
      expect(verified.status, verified.text).toBe(200);
      expect(verified.body).toMatchObject({ status: "verified" });

      const logText = capture.lines.join("\n");
      expect(capture.lines.length).toBeGreaterThan(0);
      expect(logText.includes(fakeCode)).toBe(false);
      expect(logText.includes(authorizationUrl)).toBe(false);
      expect(logText.includes("relay-state-")).toBe(false);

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
