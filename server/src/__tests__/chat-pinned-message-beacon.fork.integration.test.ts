// test-budget:allow-standalone-db: fork-only route case for the pinned-message beacon; it binds every id to the caller's company and issue on real PostgreSQL.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import type { ChatPinnedMessageBeacon } from "../routes/chat-pinned-message-beacon.js";
import { issueRoutes } from "../routes/issues.js";
import { errorHandler } from "../middleware/error-handler.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// Production route, services and PostgreSQL; nothing is mocked. The caller is a signed-in member of company A only.
suite("pinned-message beacon accepts only ids of the caller's own issue", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  const logged: ChatPinnedMessageBeacon[] = [];

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-pinned-message-beacon-");
    db = createDb(temporary.connectionString);
  }, 60_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  async function company() {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: `P${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false });
    const agentId = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId, name: `Coder ${agentId.slice(0, 4)}`, role: "engineer", status: "idle",
      adapterType: "process", adapterConfig: {}, permissions: {}, runtimeConfig: { heartbeat: { enabled: false } } });
    return { companyId, agentId };
  }

  /** An issue with one person's message and the run it woke. */
  async function chat(owner: { companyId: string; agentId: string }) {
    const issueId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId: owner.companyId, title: "Chat", status: "in_progress", priority: "medium",
      assigneeAgentId: owner.agentId });
    const commentId = randomUUID();
    await db.insert(issueComments).values({ id: commentId, companyId: owner.companyId, issueId, body: "a message", authorUserId: "user-a" });
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: owner.companyId, agentId: owner.agentId, issueId, status: "running",
      invocationSource: "on_demand", startedAt: new Date(), contextSnapshot: { issueId, wakeCommentId: commentId, wakeCommentIds: [commentId] } });
    return { ...owner, issueId, commentId, runId };
  }

  function app(memberOf: string) {
    logged.length = 0;
    const server = express(); server.use(express.json());
    server.use((req, _res, next) => {
      req.actor = { type: "board", userId: "user-a", source: "session", isInstanceAdmin: true, companyIds: [memberOf] } as never;
      next();
    });
    server.use("/api", issueRoutes(db, {} as never, { pinnedMessageBeacon: { log: fields => logged.push(fields) } }));
    server.use(errorHandler);
    return server;
  }

  const beacon = (commentId: string, runId: string): ChatPinnedMessageBeacon => ({
    commentId, runId, linkedByWindow: true, linkedBySnapshot: false, openingReadSeen: false, outputSeen: true,
    windowRowStatus: "running", windowRowStartedAt: true, socketConnected: true, visibilityState: "visible", secondsPinned: 20,
  });
  const post = (server: express.Express, companyId: string, issueId: string, body: ChatPinnedMessageBeacon) =>
    request(server).post(`/api/companies/${companyId}/issues/${issueId}/pinned-message-beacon`).send(body);

  it("logs the caller's own message and run, and refuses every id that is not this issue's", async () => {
    const a = await company();
    const b = await company();
    const own = await chat(a);
    const sibling = await chat(a);
    const foreign = await chat(b);
    const server = app(a.companyId);

    const accepted = await post(server, a.companyId, own.issueId, beacon(own.commentId, own.runId));
    expect(accepted.status).toBe(204);
    expect(logged).toEqual([beacon(own.commentId, own.runId)]);
    logged.length = 0;

    const refused = [
      // Another company's issue under the caller's company path.
      await post(server, a.companyId, foreign.issueId, beacon(foreign.commentId, foreign.runId)),
      // The caller's issue with another company's message or run.
      await post(server, a.companyId, own.issueId, beacon(foreign.commentId, own.runId)),
      await post(server, a.companyId, own.issueId, beacon(own.commentId, foreign.runId)),
      // Another issue's message or run in the same company.
      await post(server, a.companyId, own.issueId, beacon(sibling.commentId, own.runId)),
      await post(server, a.companyId, own.issueId, beacon(own.commentId, sibling.runId)),
      // Ids that name nothing.
      await post(server, a.companyId, randomUUID(), beacon(own.commentId, own.runId)),
    ];
    expect(refused.map(response => [response.status, response.body])).toEqual(refused.map(() => [404, { error: "Not found" }]));

    // A company the caller is not a member of, and path ids that are not UUIDs.
    expect((await post(server, b.companyId, foreign.issueId, beacon(foreign.commentId, foreign.runId))).status).toBe(403);
    expect((await post(server, "not-a-company", own.issueId, beacon(own.commentId, own.runId))).status).toBe(400);
    expect((await post(server, a.companyId, "not-an-issue", beacon(own.commentId, own.runId))).status).toBe(400);
    expect(logged).toEqual([]);
  });

  it("rejects extra content and limits accepted reports to twenty per actor per minute", async () => {
    const a = await company();
    const own = await chat(a);
    const server = app(a.companyId);
    const body = beacon(own.commentId, own.runId);
    const withContent = { ...body, text: "not a diagnostic field" };
    expect((await post(server, a.companyId, own.issueId, withContent)).status).toBe(400);
    expect((await post(server, a.companyId, own.issueId, { ...body, secondsPinned: 86401 })).status).toBe(400);
    expect(logged).toEqual([]);
    for (let i = 0; i < 20; i++) expect((await post(server, a.companyId, own.issueId, body)).status).toBe(204);
    expect((await post(server, a.companyId, own.issueId, body)).status).toBe(429);
    expect(logged).toHaveLength(20);
  }, 60_000);
});
