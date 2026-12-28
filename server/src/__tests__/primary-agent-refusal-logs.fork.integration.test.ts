import { randomUUID } from "node:crypto";
import { Writable } from "node:stream";
import express from "express";
import pino from "pino";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, approvals, authUsers, companies, companyMemberships, createDb, issueComments, issues, userCompanyPreferences } from "@paperclipai/db";
import { errorHandler } from "../middleware/error-handler.js";
import { HTTP_LOG_REDACT_PATHS } from "../middleware/http-log-redaction.js";
import { createHttpLogger } from "../middleware/logger.js";
import { approvalRoutes } from "../routes/approvals.js";
import { companyRoutes } from "../routes/companies.js";
import { onboardingSeedRoutes } from "../routes/onboarding-seed.js";
import { headlessQueuesEventsRoutes } from "../routes/headless-queues-events.js";
import { primaryConversationWriteGate } from "../routes/primary-agent-gates.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const captured = vi.hoisted((): Error[] => []);
vi.mock("../sentry.js", async (original) => ({
  ...await original<typeof import("../sentry.js")>(), captureException: (error: Error) => { captured.push(error); },
}));

// A member's writes into another person's chat with their primary agent, and answers for that agent, are refused.
// The real gate and routes, on a real database, behind the real HTTP logger: the refused request's text (a marker
// here) must not reach the failure log line.
const MARKER = "REFUSED-TEXT-MARKER-7f3a";
const support = await getEmbeddedPostgresTestSupport();
const describePg = support.supported ? describe : describe.skip;

describePg("failure logs of refused writes for another person's primary agent", () => {
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID();
  const owner = `owner-${randomUUID()}`;
  const member = `member-${randomUUID()}`;
  const agentId = randomUUID();
  const chatId = randomUUID();
  const approvalId = randomUUID();

  beforeAll(async () => {
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-refusal-logs-");
    db = createDb(tempDb.connectionString, { maxConnections: 6, idleTimeoutSeconds: 0, maxLifetimeSeconds: 0 });
    const now = new Date();
    await db.insert(companies).values({ id: companyId, name: "Refusal logs", issuePrefix: `R${companyId.slice(0, 6)}`, requireBoardApprovalForNewAgents: false });
    await db.insert(authUsers).values([
      { id: owner, name: "Owner Person", email: `${owner}@example.test`, emailVerified: true, createdAt: now, updatedAt: now },
      { id: member, name: "Member Person", email: `${member}@example.test`, emailVerified: true, createdAt: now, updatedAt: now },
    ]);
    await db.insert(companyMemberships).values([
      { companyId, principalType: "user", principalId: owner, status: "active", membershipRole: "member" },
      { companyId, principalType: "user", principalId: member, status: "active", membershipRole: "member" },
    ]);
    await db.insert(agents).values({ id: agentId, companyId, name: "Owner's agent", role: "general", status: "idle", adapterType: "codex_local",
      adapterConfig: {}, runtimeConfig: {}, permissions: {}, createdByUserId: owner });
    await db.insert(userCompanyPreferences).values({ companyId, userId: owner, primaryAgentId: agentId, primaryAgentInitialized: true });
    await db.insert(issues).values({ id: chatId, companyId, title: "Owner's chat", status: "todo", priority: "medium",
      assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: owner, conversationState: "active", createdByUserId: owner });
    await db.insert(approvals).values({ id: approvalId, companyId, type: "request_board_approval", requestedByAgentId: agentId,
      status: "pending", payload: { title: "May I send the update?" } });
  }, 120_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await tempDb?.cleanup();
  });

  function appLoggingTo(chunks: string[]) {
    const stream = new Writable({ write(chunk, _encoding, callback) { chunks.push(chunk.toString()); callback(); } });
    const app = express();
    app.use(express.json());
    app.use(createHttpLogger(pino({ redact: [...HTTP_LOG_REDACT_PATHS] }, stream)));
    app.use((req, _res, next) => {
      req.actor = { type: "board", userId: member, companyIds: [companyId], source: "session", isInstanceAdmin: false,
        memberships: [{ companyId, membershipRole: "member", status: "active" }] } as typeof req.actor;
      next();
    });
    app.use("/api", primaryConversationWriteGate(db));
    app.use("/api", headlessQueuesEventsRoutes(db, { deploymentMode: "authenticated" }));
    app.use("/api", approvalRoutes(db));
    app.use(errorHandler);
    return app;
  }

  it.each([
    ["a comment in the owner's chat", "post", () => `/api/issues/${chatId}/comments`, { body: MARKER }],
    ["a rename of the owner's chat", "patch", () => `/api/issues/${chatId}`, { title: MARKER }],
    ["an approval of what the owner's agent requested", "post", () => `/api/approvals/${approvalId}/approve`, { decisionNote: MARKER }],
    ["a post scheduled into the owner's chat", "post", () => `/api/companies/${companyId}/schedules`, { target: chatId, message: MARKER, in: "1h" }],
  ] as const)("keeps the refused text of %s out of the failure log", async (_label, method, path, body) => {
    const chunks: string[] = [];
    const response = await request(appLoggingTo(chunks))[method](path()).send(body);

    expect(response.status, JSON.stringify(response.body)).toBe(403);
    const output = chunks.join("");
    expect(output, "the refused text").not.toContain(MARKER);
    const failures = output.trim().split("\n").filter(Boolean).map((line) => JSON.parse(line))
      .filter((entry) => entry.res?.statusCode === 403 || entry.reqBody !== undefined);
    expect(failures).toHaveLength(1);
    expect(failures[0].reqBody).toBe("[REDACTED]");
    expect(failures[0].reqParams).toBeUndefined();
  });

  it.each([
    ["a company import the safe route refuses (replace)", (): string => `/api/companies/${companyId}/imports/apply`, {
      source: { type: "inline", files: { "COMPANY.md": `---\nname: Acme\n---\n${MARKER}` } },
      target: { mode: "existing_company", companyId }, collisionStrategy: "replace",
    }],
    ["a board import with a body the route rejects", (): string => `/api/companies/import`, {
      source: { type: "inline", files: { "COMPANY.md": MARKER } }, target: { mode: "nowhere" },
    }],
    ["an onboarding seed with a body the route rejects", (): string => `/api/companies/${companyId}/onboarding-seed`, {
      mission: MARKER, firstTask: { title: MARKER }, unexpected: true,
    }],
  ] as const)("keeps the mission and task text of %s out of the failure log", async (_label, path, body) => {
    const chunks: string[] = [];
    const stream = new Writable({ write(chunk, _encoding, callback) { chunks.push(chunk.toString()); callback(); } });
    const app = express();
    app.use(express.json());
    app.use(createHttpLogger(pino({ redact: [...HTTP_LOG_REDACT_PATHS] }, stream)));
    app.use((req, _res, next) => {
      req.actor = { type: "board", userId: member, companyIds: [companyId], source: "session", isInstanceAdmin: false,
        memberships: [{ companyId, membershipRole: "member", status: "active" }] } as typeof req.actor;
      next();
    });
    app.use("/api/companies", companyRoutes(db));
    app.use("/api", onboardingSeedRoutes(db));
    app.use(errorHandler);

    const response = await request(app).post(path()).send(body);

    expect(response.status, JSON.stringify(response.body)).toBeGreaterThanOrEqual(400);
    const output = chunks.join("");
    expect(output, "the mission and task text").not.toContain(MARKER);
    const failures = output.trim().split("\n").filter(Boolean).map((line) => JSON.parse(line))
      .filter((entry) => entry.reqBody !== undefined);
    expect(failures).toHaveLength(1);
    expect(failures[0].reqBody).toBe("[REDACTED]");
  });

  it("keeps from a stack only lines shaped as frames, whatever follows the exact message", async () => {
    const chunks: string[] = [];
    const stream = new Writable({ write(chunk, _encoding, callback) { chunks.push(chunk.toString()); callback(); } });
    const app = express();
    app.use(express.json());
    app.use(createHttpLogger(pino({ redact: [...HTTP_LOG_REDACT_PATHS] }, stream)));
    app.post("/api/issues/:id/comments", () => {
      // An error whose stack carries more than frames after its exact header: an indented line of what was written.
      const error = new Error("Insert failed");
      error.stack = `Error: Insert failed\n    at ${MARKER} the note a person wrote\n    at handler (/srv/app/routes.js:10:5)`;
      throw error;
    });
    app.use(errorHandler);

    const response = await request(app).post(`/api/issues/${chatId}/comments`).send({ body: "anything" });

    expect(response.status).toBe(500);
    const output = chunks.join("");
    expect(output, "the written line").not.toContain(MARKER);
    expect(output, "control: a real frame stays").toContain("at handler (/srv/app/routes.js:10:5)");
  });

  it("keeps a real database failure's text out of every log line, even a multiline text that looks like a stack frame", async () => {
    // A real Drizzle failure on the real database: its message quotes the bound parameters, here a comment's text.
    const written = `first line\n    at forged (${MARKER}:1:1)\nlast line ${MARKER}`;
    const chunks: string[] = [];
    const stream = new Writable({ write(chunk, _encoding, callback) { chunks.push(chunk.toString()); callback(); } });
    const app = express();
    app.use(express.json());
    app.use(createHttpLogger(pino({ redact: [...HTTP_LOG_REDACT_PATHS] }, stream)));
    app.post("/api/issues/:id/comments", async (req, res) => {
      // A comment for a company that does not exist: the insert fails on its foreign key.
      await db.insert(issueComments).values({ companyId: randomUUID(), issueId: req.params.id as string, body: (req.body as { body: string }).body });
      res.status(201).end();
    });
    app.use(errorHandler);

    const response = await request(app).post(`/api/issues/${chatId}/comments`).send({ body: written });

    expect(response.status).toBe(500);
    const output = chunks.join("");
    expect(output, "the written text").not.toContain(MARKER);
    expect(output).not.toContain("first line");
    const [line] = output.trim().split("\n").filter(Boolean).map((entry) => JSON.parse(entry));
    expect(line.errorContext.name, "the failure's type stays").toBeTruthy();
  });

  it("keeps a link route's failed statement out of the log line and the error sink: people, a claim, a message, the other server's text", async () => {
    const chunks: string[] = [];
    const stream = new Writable({ write(chunk, _encoding, callback) { chunks.push(chunk.toString()); callback(); } });
    const app = express();
    app.use(express.json());
    app.use(createHttpLogger(pino({ redact: [...HTTP_LOG_REDACT_PATHS] }, stream)));
    const paths = [`/api/companies/${randomUUID()}/primary-agent-account-links`, `/api/companies/${randomUUID()}/primary-agent-links/me/x/stop`,
      "/api/agents/me/primary-agent-links/x/messages", "/api/primary-agent-link-exchange"];
    app.post(paths, async (req) => {
      await db.insert(issueComments).values({ companyId: randomUUID(), issueId: randomUUID(), body: (req.body as { body: string }).body });
    });
    app.use(errorHandler);
    captured.length = 0;
    for (const path of paths) expect((await request(app).post(path).send({ body: `first line\n${MARKER}` })).status).toBe(500);
    expect(chunks.join("")).not.toContain(MARKER);
    expect(captured).toHaveLength(paths.length);
    for (const error of captured) {
      expect([error.message, String(error.stack).includes(MARKER), error.cause]).toEqual(["Request failed", false, undefined]);
      expect(error.stack, "the stack frames stay").toMatch(/\n\s+at /);
    }
  });

  it("keeps the root cause of a server fault on such a route, without its text", async () => {
    // The real HTTP logger and error handler; the route fails as a write might when its storage fails, with an error
    // whose message quotes what was written.
    const chunks: string[] = [];
    const stream = new Writable({ write(chunk, _encoding, callback) { chunks.push(chunk.toString()); callback(); } });
    const app = express();
    app.use(express.json());
    app.use(createHttpLogger(pino({ redact: [...HTTP_LOG_REDACT_PATHS] }, stream)));
    app.post("/api/issues/:id/comments", () => {
      throw Object.assign(new Error(`could not store comment "${MARKER}"`), { code: "STORE_FAILED" });
    });
    app.use(errorHandler);

    const response = await request(app).post(`/api/issues/${chatId}/comments`).send({ body: MARKER });

    expect(response.status).toBe(500);
    const output = chunks.join("");
    expect(output, "the written text").not.toContain(MARKER);
    const [line] = output.trim().split("\n").filter(Boolean).map((entry) => JSON.parse(entry));
    expect(line.reqBody).toBe("[REDACTED]");
    expect(line.errorContext).toMatchObject({ name: "Error", code: "STORE_FAILED" });
    expect(line.errorContext.stack, "the stack frames").toMatch(/^\s+at /);
    expect(line.err).toMatchObject({ message: "Request failed", code: "STORE_FAILED" });
    expect(line.err.stack).toMatch(/^Error: Request failed\n\s+at /);
  });
});
