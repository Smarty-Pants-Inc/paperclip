// test-budget:allow-standalone-db: fork-only caught RED (failed HTTP chat sends logged the message under reqBody); agent-chat-messages.test.ts is an upstream file that fork cases may not extend
//
// Fork-only: what the request log keeps when `POST /api/agents/me/chat/messages`
// fails. The chat message is private until it is posted, and a failed send
// posted nothing, so its failed-request log line must not hold the text. The
// route, the service, the database, the HTTP logger and the error handler are
// the real ones; only the agent's authentication is set directly, as the
// route reads it from `req.actor`.
import { randomBytes, randomUUID } from "node:crypto";
import { Writable } from "node:stream";
import express from "express";
import pino from "pino";
import { sql } from "drizzle-orm";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import * as sentry from "../sentry.js";
import { errorHandler } from "../middleware/error-handler.js";
import { HTTP_LOG_REDACT_PATHS } from "../middleware/http-log-redaction.js";
import { createHttpLogger } from "../middleware/logger.js";
import { agentChatMessageRoutes } from "../routes/agent-chat-messages.js";
import { boardChatRoutes } from "../routes/board-chat.js";
import { CHAT_MESSAGE_CONTENTION_MESSAGE } from "../services/agent-chat-messages.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";
import { recoveryPostgresSupport as support } from "./helpers/recovery-postgres.js";

(support.supported ? describe : describe.skip)("failed HTTP chat sends keep the message out of the request log", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const originalSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  const originalMasterKey = process.env.PAPERCLIP_SECRETS_MASTER_KEY;
  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    process.env.PAPERCLIP_SECRETS_MASTER_KEY = randomBytes(32).toString("hex");
    server = await startRunnerApiTestServer({ humanSessions: true });
    await instanceSettingsService(server.db).updateExperimental({ enableAgentChat: true });
  }, 60_000);
  afterAll(async () => {
    await server?.db.execute(sql`drop trigger if exists fork_chat_log_fault on issue_comments`);
    await server?.db.execute(sql`drop function if exists fork_chat_log_fault()`);
    await server?.close();
    if (originalSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = originalSecret;
    if (originalMasterKey === undefined) delete process.env.PAPERCLIP_SECRETS_MASTER_KEY;
    else process.env.PAPERCLIP_SECRETS_MASTER_KEY = originalMasterKey;
  });
  const fixture = () => server.fixture({ connectionScenario: "fresh", apiToolsEnabled: false, disableWakeOnDemand: true });

  async function sendOverHttp(actor: Record<string, unknown>, body: unknown, path = "/api/agents/me/chat/messages") {
    const lines: string[] = [];
    const stream = new Writable({ write(chunk, _encoding, callback) { lines.push(chunk.toString()); callback(); } });
    const app = express();
    app.use(express.json());
    app.use(createHttpLogger(pino({ redact: [...HTTP_LOG_REDACT_PATHS] }, stream)));
    app.use((req, _res, next) => { (req as any).actor = actor; next(); });
    app.use("/api", agentChatMessageRoutes(server.db));
    app.use("/api", boardChatRoutes(server.db, { deploymentMode: "authenticated" }));
    app.use(errorHandler);
    const response = await request(app).post(path).send(body as object);
    const logs = lines.flatMap(chunk => chunk.trim().split("\n").filter(Boolean)).map(line => JSON.parse(line) as Record<string, unknown>);
    return { response, logs, text: lines.join("") };
  }

  // The database refuses this one comment insert with the given SQLSTATE, as a
  // deadlock victim (40P01) or another failure would. Nothing else changes.
  async function failCommentInsert(body: string, sqlState: string) {
    await server.db.execute(sql.raw(`create or replace function fork_chat_log_fault() returns trigger language plpgsql as $$
      begin
        if new.body = ${"'" + body.replace(/'/g, "''") + "'"} then
          raise exception 'injected comment insert failure' using errcode = '${sqlState}';
        end if;
        return new;
      end $$`));
    await server.db.execute(sql`drop trigger if exists fork_chat_log_fault on issue_comments`);
    await server.db.execute(sql`create trigger fork_chat_log_fault before insert on issue_comments
      for each row execute function fork_chat_log_fault()`);
  }

  it("keeps the message out of the log when every attempt rolls back (503, delivery unconfirmed)", async () => {
    const f = await fixture();
    const canary = `private-chat-canary-${randomUUID()}`;
    await failCommentInsert(canary, "40P01");
    const { response, logs, text } = await sendOverHttp(
      { type: "agent", companyId: f.companyId, agentId: f.agentId, runId: f.runId },
      { body: canary, idempotencyKey: `key-${randomUUID()}` },
    );
    // The agent's answer is unchanged by this fix.
    expect(response.status).toBe(503);
    expect(response.body).toMatchObject({ error: CHAT_MESSAGE_CONTENTION_MESSAGE, code: "chat_message_unconfirmed" });
    const failed = logs.filter(log => (log.res as { statusCode?: number } | undefined)?.statusCode === 503);
    expect(failed).toHaveLength(1);
    expect(failed[0].reqBody).toBe("[REDACTED]");
    expect(text).not.toContain(canary);
  });

  it("keeps the message out of the log when the comment insert fails for another reason (500)", async () => {
    const f = await fixture();
    const canary = `private-chat-canary-${randomUUID()}`;
    await failCommentInsert(canary, "P0001");
    const { response, logs, text } = await sendOverHttp(
      { type: "agent", companyId: f.companyId, agentId: f.agentId, runId: f.runId },
      { body: canary, idempotencyKey: `key-${randomUUID()}` },
    );
    expect(response.status).toBe(500);
    expect(JSON.stringify(response.body)).not.toContain(canary);
    const failed = logs.filter(log => (log.res as { statusCode?: number } | undefined)?.statusCode === 500);
    expect(failed).toHaveLength(1);
    expect(failed[0].reqBody).toBe("[REDACTED]");
    expect(text).not.toContain(canary);
  });

  it("reports a failed chat write with diagnostics only when tasks.privacy is set", async () => {
    const f = await fixture();
    const body = `chat-fixture-${randomUUID()}`;
    await failCommentInsert(body, "P0001");
    // Observe what the real error handler hands to the reporter, without replacing its implementation.
    const reports = vi.spyOn(sentry, "captureException");
    vi.stubEnv("PAPERCLIP_HIDDEN_SETTINGS", "tasks.privacy");
    try {
      const { response, text } = await sendOverHttp(
        { type: "agent", companyId: f.companyId, agentId: f.agentId, runId: f.runId },
        { body, idempotencyKey: `key-${randomUUID()}` },
      );
      expect(response.status).toBe(500);
      expect(text.includes(body)).toBe(false);
      const reportsForRun = reports.mock.calls.filter(([, reference]) => reference?.runId === f.runId);
      expect(reportsForRun).toHaveLength(1);
      const error = reportsForRun[0]![0] as Error;
      expect(`${error.stack} ${JSON.stringify(error)}`.includes(body)).toBe(false);
      expect(error).toMatchObject({ diagnostics: { routeFamily: "person_text", method: "POST", status: 500, databaseErrorCode: "P0001" } });
    } finally {
      reports.mockRestore();
      vi.unstubAllEnvs();
    }
  });

  it.each([
    ["refused before the send runs (403, no task run)", { type: "board", userId: "board-user", source: "session" }, 403],
    ["refused for a malformed body (400)", null, 400],
  ] as const)("keeps the message out of the log when %s", async (_label, boardActor, status) => {
    const f = await fixture();
    const canary = `private-chat-canary-${randomUUID()}`;
    const actor = boardActor ?? { type: "agent", companyId: f.companyId, agentId: f.agentId, runId: f.runId };
    const body = status === 400
      ? { body: canary, idempotencyKey: `key-${randomUUID()}`, unexpected: true }
      : { body: canary, idempotencyKey: `key-${randomUUID()}` };
    const { response, logs, text } = await sendOverHttp(actor, body);
    expect(response.status).toBe(status);
    const failed = logs.filter(log => (log.res as { statusCode?: number } | undefined)?.statusCode === status);
    expect(failed).toHaveLength(1);
    expect(failed[0].reqBody).toBe("[REDACTED]");
    expect(text).not.toContain(canary);
  });

  it("keeps a Conference Room message out of the log when its chat route refuses it", async () => {
    const f = await fixture();
    const canary = `private-chat-canary-${randomUUID()}`;
    const { response, logs, text } = await sendOverHttp(
      { type: "board", userId: f.responsibleUserId, source: "session", companyIds: [f.companyId] },
      { companyId: f.companyId, message: canary },
      "/api/board/chat/stream",
    );
    expect(response.status).toBe(403);
    const failed = logs.filter(log => (log.res as { statusCode?: number } | undefined)?.statusCode === 403);
    expect(failed).toHaveLength(1);
    expect(failed[0].reqBody).toBe("[REDACTED]");
    expect(text).not.toContain(canary);
  });

  it("still logs the body of a failed request on other routes", async () => {
    const canary = `ordinary-body-canary-${randomUUID()}`;
    const { response, logs } = await sendOverHttp({ type: "none", source: "none" }, { note: canary }, "/api/agents/me/chat/other");
    expect(response.status).toBe(404);
    const failed = logs.filter(log => (log.res as { statusCode?: number } | undefined)?.statusCode === 404);
    expect(failed).toHaveLength(1);
    expect(failed[0].reqBody).toEqual({ note: canary });
  });
});
