import { createHash, randomBytes, randomUUID } from "node:crypto";
import express, { type Request } from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { activityLog, agents, authUsers, companies, companyMemberships, createDb, issues, type Db } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { logger } from "../middleware/logger.js";
import { activityRoutes } from "../routes/activity.js";
import { fileResourceRoutes } from "../routes/file-resources.js";
import { issueRoutes } from "../routes/issues.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../services/delivery-work-notifications.js";
import { createPublicMcpEvents } from "../services/public-mcp/events.js";
import type { EventFetch } from "../services/public-mcp/event-webhooks.js";
import { createPublicMcpOAuth } from "../services/public-mcp/oauth.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// A bad id in an event hint must not hold the queue. The routes, the subscription, the queue and the database are real;
// only the subscriber's own web server, which is outside the product, is played by the test.
const support = await getEmbeddedPostgresTestSupport();
const config = { origin: "https://paperclip.example", resource: "https://paperclip.example/mcp/paperclip" };
const redirectUri = "https://client.example/callback";

describe.skipIf(!support.supported)("event hints with an id of the wrong form", () => {
  let temp: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  const cleanup: Array<() => Promise<unknown>> = [];
  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("base64"));
    temp = await startEmbeddedPostgresTestDatabase("paperclip-event-hints-");
    db = createDb(temp.connectionString);
  }, 90_000);
  afterEach(async () => {
    for (const close of cleanup.splice(0).reverse()) await close();
    vi.restoreAllMocks();
  });
  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await temp?.cleanup(); vi.unstubAllEnvs(); });

  async function subscribedTask() {
    const userId = randomUUID();
    const prefix = "H" + randomBytes(3).toString("hex").toUpperCase();
    await db.insert(authUsers).values({ id: userId, name: "Person", email: `${userId}@example.com`, createdAt: new Date(), updatedAt: new Date() });
    const [company] = await db.insert(companies).values({ name: "Team", issuePrefix: prefix }).returning();
    await db.insert(companyMemberships).values({ companyId: company!.id, principalType: "user", principalId: userId, membershipRole: "admin", status: "active" });
    const [agent] = await db.insert(agents).values({ companyId: company!.id, name: "Reader", role: "engineer", adapterType: "process", status: "idle" }).returning();
    const [task] = await db.insert(issues).values({ companyId: company!.id, title: "Watched", status: "todo", issueNumber: 7, identifier: `${prefix}-7` }).returning();
    const person: Request["actor"] = { type: "board", source: "session", userId, companyIds: [company!.id],
      memberships: [{ companyId: company!.id, membershipRole: "admin", status: "active" }] };

    const oauth = createPublicMcpOAuth(db, config);
    const client = await oauth.register({ client_name: "Watcher", redirect_uris: [redirectUri] }, randomUUID());
    const verifier = randomBytes(32).toString("base64url");
    const url = await oauth.authorize({ client_id: client.client_id, redirect_uri: redirectUri, resource: config.resource,
      scope: "paperclip:read offline_access", state: "state", response_type: "code",
      code_challenge: createHash("sha256").update(verifier).digest("base64url"), code_challenge_method: "S256" });
    const consent = await oauth.consent(url.split("/").at(-1)!, person, { decision: "approve", companyId: company!.id, allowWrites: false });
    const tokens = await oauth.token({ grant_type: "authorization_code", client_id: client.client_id, redirect_uri: redirectUri,
      resource: config.resource, code: new URL(consent.redirectUrl).searchParams.get("code")!, code_verifier: verifier });

    const received: Array<{ taskId: string; status: string }> = [];
    const subscriber: EventFetch = async (_url, init) => {
      const body = JSON.parse(String(init.body));
      if (body.type === "verification") return Response.json({ challenge: body.challenge });
      received.push(body.data);
      return new Response(null, { status: 204 });
    };
    const events = createPublicMcpEvents(db, oauth, async () => task, { fetch: subscriber });
    const failures: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => { failures.push(error); } });
    const worker = events.start(coordinator);
    cleanup.push(async () => { await coordinator.stop(); await events.stop(); });
    await worker.ready;
    await events.subscribe(await oauth.authenticate(tokens.access_token), { name: "paperclip.task.status_changed",
      arguments: { companyId: company!.id, taskId: task!.id }, delivery: { mode: "webhook", url: "https://receiver.example/events",
        secret: "whsec_" + randomBytes(32).toString("base64") } });

    const app = (actor: Request["actor"]) => {
      const server = express();
      server.use(express.json());
      server.use((req, _res, next) => { req.actor = actor; next(); });
      server.use("/api", fileResourceRoutes(db), activityRoutes(db), issueRoutes(db, {} as never));
      server.use(errorHandler);
      return server;
    };
    const warned = vi.spyOn(logger, "warn");
    // The queue has read everything it was told so far, or has failed to.
    const read = () => vi.waitFor(() => expect(events.reconciliationSnapshot().reconciled || failures.length > 0).toBe(true),
      { timeout: 10_000, interval: 10 });
    await read();
    return {
      read,
      company: company!, task: task!, agent: agent!, failures, received,
      asAgent: app({ type: "agent", agentId: agent!.id, companyId: company!.id, source: "agent_key" }),
      asPerson: app(person),
      lines: () => warned.mock.calls.map(call => call.at(-1)).filter(text => /event hint|event scan/i.test(String(text))),
    };
  }

  const delivered = (f: Awaited<ReturnType<typeof subscribedTask>>, status: string) =>
    vi.waitFor(() => expect(f.received).toContainEqual(expect.objectContaining({ taskId: f.task.id, status })), { timeout: 25_000, interval: 50 });

  it("delivers a task's change after an agent asked for a task's files by its number", async () => {
    const f = await subscribedTask();
    expect((await request(f.asAgent).get(`/api/issues/${f.task.identifier}/file-resources/list`)).status).toBe(403);
    await f.read();
    expect((await request(f.asPerson).patch(`/api/issues/${f.task.id}`).send({ status: "in_review" })).status).toBe(200);
    await delivered(f, "in_review");
    expect(f.failures).toEqual([]);
    // The number is not sent as a hint at all, so there is nothing to ignore either.
    expect(f.lines()).toEqual([]);
    // The refusal is recorded as before, by the number the agent used.
    const rows = await db.select().from(activityLog).where(and(eq(activityLog.companyId, f.company.id), eq(activityLog.entityId, f.task.identifier!)));
    expect(rows.map(row => row.action)).toEqual(["issue.file_resource_list_denied"]);
  }, 60_000);

  it("delivers a task's change after a person's activity row named a task by its number", async () => {
    const f = await subscribedTask();
    expect((await request(f.asPerson).post(`/api/companies/${f.company.id}/activity`)
      .send({ actorId: "person", action: "issue.noted", entityType: "issue", entityId: f.task.identifier })).status).toBe(201);
    await f.read();
    expect((await request(f.asPerson).patch(`/api/issues/${f.task.id}`).send({ status: "in_review" })).status).toBe(200);
    await delivered(f, "in_review");
    expect(f.failures).toEqual([]);
    // The number is not sent as a hint at all, so there is nothing to ignore either.
    expect(f.lines()).toEqual([]);
  }, 60_000);

  it.each(["task", "binding", "company"])("drops a bad %s id that another server process sent, with one line per value", async kind => {
    const f = await subscribedTask();
    const hint = `${kind}:${f.task.identifier}`;
    for (let sent = 0; sent < 3; sent++) await db.transaction(tx => notifyDeliveryWork(tx, DELIVERY_QUEUES.mcpEvents, hint));
    await f.read();
    expect((await request(f.asPerson).patch(`/api/issues/${f.task.id}`).send({ status: "in_review" })).status).toBe(200);
    await delivered(f, "in_review");
    expect(f.failures).toEqual([]);
    expect(f.lines()).toHaveLength(1);
  }, 60_000);

  it("logs the kind and the count of bad ids, never what the caller sent", async () => {
    const f = await subscribedTask();
    const logged = vi.spyOn(logger, "warn");
    for (const word of ["marked-word", "second-marked-word"]) {
      await db.transaction(tx => notifyDeliveryWork(tx, DELIVERY_QUEUES.mcpEvents, `task:${word}`));
      await f.read();
    }
    expect(f.lines()).toHaveLength(2);
    expect(JSON.stringify(logged.mock.calls)).not.toContain("marked-word");
    expect(logged.mock.calls.map(([fields]) => fields)).toEqual([{ queue: DELIVERY_QUEUES.mcpEvents, kind: "task", count: 1 },
      { queue: DELIVERY_QUEUES.mcpEvents, kind: "task", count: 2 }]);
  }, 60_000);

  it("gives up a scan that failed five times in a row, and scans everything instead", async () => {
    const f = await subscribedTask();
    // PostgreSQL refuses this text in any query, and nothing before the query can tell.
    await db.transaction(tx => notifyDeliveryWork(tx, DELIVERY_QUEUES.mcpEvents, "subscription\u0000"));
    await f.read();
    expect((await request(f.asPerson).patch(`/api/issues/${f.task.id}`).send({ status: "in_review" })).status).toBe(200);
    await delivered(f, "in_review");
    expect(f.failures).toHaveLength(5);
    expect(f.lines()).toHaveLength(1);
    // The next hint is a narrow one again, and works.
    expect((await request(f.asPerson).patch(`/api/issues/${f.task.id}`).send({ status: "done" })).status).toBe(200);
    await delivered(f, "done");
    expect(f.failures).toHaveLength(5);
  }, 60_000);
});
