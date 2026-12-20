// test-budget:allow-standalone-db: two servers in one process, each with its own embedded database and 127.0.0.1 listener, talking real HTTP
//
// Messages between one person's primary agents in two companies, on two servers and on one. Everything is driven
// through the servers' own entry points: an instance admin signs in to make the links and turn the switches, the
// person signs in to read their thread, and each primary agent calls the message routes with its own key on a live,
// task-bound run. What each server stored is read back from its own database and routes.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agentApiKeys, agentWakeupRequests, agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns,
  instanceUserRoles, issueAccessGrants, issueComments, issues, primaryAgentLinks, userCompanyPreferences, type Db,
} from "@paperclipai/db";
import { createApp } from "../app.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const SESSION_HEADER = "x-test-session-user";
const env = {
  PAPERCLIP_PRIMARY_AGENT_LINKS_ALLOW_INSECURE_LOOPBACK: "true",
  PAPERCLIP_SECRETS_MASTER_KEY: randomBytes(32).toString("hex"),
} as const;

type TestServer = {
  name: string;
  db: Db;
  app: Awaited<ReturnType<typeof createApp>>;
  origin: string;
  /** Stop answering on the address (the database and the process stay). */
  close(): Promise<void>;
  /** Answer again on the same address. */
  reopen(): Promise<void>;
  stop(): Promise<void>;
};

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("messages between a person's primary agents in two companies", () => {
  const previousEnv: Record<string, string | undefined> = {};
  let s1: TestServer;
  let s2: TestServer;
  let issueCounter = 0;

  async function startServer(name: string): Promise<TestServer> {
    const database = await startEmbeddedPostgresTestDatabase(`primary-agent-link-messages-${name}-`, { localOnly: true });
    const db = createDb(database.connectionString);
    const directory = await mkdtemp(join(tmpdir(), `primary-agent-link-messages-${name}-`));
    let http: Server = createServer();
    http.listen(0, "127.0.0.1");
    await once(http, "listening");
    const port = (http.address() as AddressInfo).port;
    const origin = `http://127.0.0.1:${port}`;
    const app = await createApp(db, {
      uiMode: "none", serverPort: port, bindHost: "127.0.0.1", allowedHostnames: ["127.0.0.1"],
      deploymentMode: "authenticated", deploymentExposure: "private", authReady: true, companyDeletionEnabled: false,
      authPublicBaseUrl: origin, managedPluginAutoInstall: [], serverMetricsEnabled: false,
      storageService: createStorageService(createLocalDiskStorageProvider(directory)),
      decisionServiceOptions: { wakeOriginAgent: async () => null },
      resolveSession: async (req) => {
        const userId = req.header(SESSION_HEADER);
        return userId ? { session: { id: `session-${userId}`, userId }, user: { id: userId, name: "Made-up person", email: `${userId}@example.test` } } as never : null;
      },
    });
    await app.locals.bundledPluginsStartup;
    http.on("request", app);
    const closeHttp = async () => {
      if (!http.listening) return;
      http.closeAllConnections();
      await new Promise<void>((resolve) => http.close(() => resolve()));
    };
    return {
      name, db, app, origin,
      close: closeHttp,
      async reopen() {
        if (http.listening) return;
        http = createServer(app);
        http.listen(port, "127.0.0.1");
        await once(http, "listening");
      },
      async stop() {
        await closeHttp();
        await app.locals.paperclipShutdown?.();
        await db.$client.end({ timeout: 5 });
        await database.cleanup();
        await rm(directory, { recursive: true, force: true });
      },
    };
  }

  // ---- Made-up people, companies and agents, written as the product's own sign-up and hiring would leave them ----

  async function person(s: TestServer, label: string) {
    const id = `${label}-${randomUUID().slice(0, 8)}`;
    await s.db.insert(authUsers).values({ id, name: label, email: `${id}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    return id;
  }

  async function instanceAdmin(s: TestServer) {
    const id = await person(s, "admin");
    await s.db.insert(instanceUserRoles).values({ userId: id, role: "instance_admin" });
    return id;
  }

  async function company(s: TestServer, name: string) {
    const id = randomUUID();
    await s.db.insert(companies).values({ id, name, issuePrefix: `L${id.replaceAll("-", "").slice(0, 7).toUpperCase()}` });
    return id;
  }

  async function member(s: TestServer, companyId: string, userId: string, role: "owner" | "operator" = "operator") {
    await s.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: role, status: "active" });
  }

  /** An agent; when `primaryFor` names people, it is each one's current primary agent in the company. */
  async function agent(s: TestServer, companyId: string, name: string, primaryFor: string[] = []) {
    const id = randomUUID();
    // No adapter runs here: a wake is recorded and kept waiting, so the test reads each wake request as it was made.
    await s.db.insert(agents).values({ id, companyId, name, role: "engineer", adapterType: "process", status: "idle",
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } } });
    for (const userId of primaryFor) {
      await s.db.insert(userCompanyPreferences).values({ companyId, userId, primaryAgentId: id, primaryAgentInitialized: true })
        .onConflictDoUpdate({ target: [userCompanyPreferences.companyId, userCompanyPreferences.userId], set: { primaryAgentId: id } });
    }
    return id;
  }

  /** The agent's own key, issued for the person it works for. */
  async function agentKey(s: TestServer, companyId: string, agentId: string, responsibleUserId: string) {
    const token = `agent-${randomUUID()}`;
    await s.db.insert(agentApiKeys).values({ companyId, agentId, name: "Run key", responsibleUserId,
      keyHash: createHash("sha256").update(token).digest("hex") });
    return token;
  }

  /** A live run of the agent, bound to one task it owns, as the heartbeat leaves it when the run starts. */
  async function liveRun(s: TestServer, input: {
    companyId: string; agentId: string; responsibleUserId: string | null; keyUserId: string;
    task?: { visibility?: "open" | "private"; responsibleUserId?: string | null; existingIssueId?: string };
  }) {
    const runId = randomUUID();
    let issueId = input.task?.existingIssueId;
    if (!issueId) {
      issueId = randomUUID();
      issueCounter += 1;
      await s.db.insert(issues).values({ id: issueId, companyId: input.companyId, issueNumber: 1000 + issueCounter,
        identifier: `RUN-${issueCounter}-${issueId.slice(0, 6)}`, title: "Ask the other company", status: "in_progress",
        workMode: "standard", assigneeAgentId: input.agentId, visibility: input.task?.visibility ?? "open",
        responsibleUserId: input.task?.responsibleUserId ?? input.responsibleUserId });
    }
    await s.db.insert(heartbeatRuns).values({ id: runId, companyId: input.companyId, agentId: input.agentId, status: "running",
      responsibleUserId: input.responsibleUserId, invocationSource: "assignment", triggerDetail: "system", issueId,
      contextSnapshot: { issueId } });
    await s.db.update(issues).set({ status: "in_progress", executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    const token = await agentKey(s, input.companyId, input.agentId, input.keyUserId);
    return { runId, issueId, headers: { authorization: `Bearer ${token}`, "x-paperclip-run-id": runId } };
  }

  type Run = Awaited<ReturnType<typeof liveRun>>;
  // A signed-in browser session on a loopback address: the board's own development origin is a trusted one.
  const asPerson = (userId: string) => ({ [SESSION_HEADER]: userId, origin: "http://localhost:3100" });

  async function makeLink(s: TestServer, admin: string, companyId: string, userId: string, peer: { server: string; companyId: string; userId: string; companyName: string }) {
    const res = await request(s.origin).post(`/api/companies/${companyId}/primary-agent-links`).set(asPerson(admin))
      .send({ userId, peer, checkedAt: new Date(Date.now() - 60_000).toISOString() });
    expect(res.status, JSON.stringify(res.body)).toBe(201);
    return res.body.link.id as string;
  }

  async function adminLink(s: TestServer, admin: string, companyId: string, linkId: string) {
    const res = await request(s.origin).get(`/api/companies/${companyId}/primary-agent-links`).set(asPerson(admin));
    expect(res.status).toBe(200);
    return (res.body.links as Array<{ id: string; state: string; threadIssueId: string | null }>).find((link) => link.id === linkId)!;
  }

  const list = (s: TestServer, run: Run) => request(s.origin).get("/api/agents/me/primary-agent-links").set(run.headers);
  const send = (s: TestServer, run: Run, linkId: string, input: { body: string; idempotencyKey: string; inReplyToMessageId?: string }) =>
    request(s.origin).post(`/api/agents/me/primary-agent-links/${linkId}/messages`).set(run.headers).send(input);

  async function threadOf(s: TestServer, linkId: string) {
    const [half] = await s.db.select().from(primaryAgentLinks).where(eq(primaryAgentLinks.id, linkId));
    return half?.threadIssueId ?? null;
  }

  async function threadComments(s: TestServer, linkId: string) {
    const thread = await threadOf(s, linkId);
    if (!thread) return [];
    return s.db.select().from(issueComments).where(eq(issueComments.issueId, thread)).orderBy(issueComments.createdAt);
  }

  /** The wake requests a delivered link message made for this agent, whatever the heartbeat then did with each. */
  async function wakes(s: TestServer, agentId: string) {
    return s.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, agentId),
      eq(agentWakeupRequests.source, "automation"), sql`${agentWakeupRequests.payload}->>'linkId' is not null`));
  }

  const marker = (comment: { metadata: unknown }) =>
    (comment.metadata as { primaryAgentLink?: { messageId?: string; direction?: string; inReplyToMessageId?: string | null } } | null)?.primaryAgentLink;

  async function audit(s: TestServer, admin: string, companyId: string, linkId: string) {
    const res = await request(s.origin).get(`/api/companies/${companyId}/primary-agent-links/audit`)
      .query({ linkId, limit: 500 }).set(asPerson(admin));
    expect(res.status).toBe(200);
    return { text: JSON.stringify(res.body), events: res.body.events as Array<Record<string, unknown>> };
  }

  async function setGuard(s: TestServer, admin: string, enabled: boolean) {
    const res = await request(s.origin).patch("/api/instance/settings/experimental").set(asPerson(admin)).send({ enablePrimaryAgentLinks: enabled });
    expect(res.status, JSON.stringify(res.body)).toBe(200);
  }

  async function setKillSwitch(s: TestServer, admin: string, stopped: boolean) {
    const res = await request(s.origin).patch("/api/instance/settings/general").set(asPerson(admin)).send({ primaryAgentLinksStopped: stopped });
    expect(res.status, JSON.stringify(res.body)).toBe(200);
  }

  /** The company setting, changed by a signed-in owner through the server's own app (its address may be closed). */
  async function setCompanySetting(s: TestServer, owner: string, companyId: string, enabled: boolean) {
    const res = await request(s.app).put(`/api/companies/${companyId}/primary-agents-cross-company`).set(asPerson(owner)).send({ enabled });
    expect(res.status, JSON.stringify(res.body)).toBe(200);
  }

  // ---- The world: Ada and Ben linked across servers, Ada also across two companies on server 1, Cy linked nowhere ----
  const w = {} as {
    admin1: string; admin2: string; owner1: string; owner2: string;
    a1: string; a2: string; b1: string;
    ada1: string; ada2: string; ben1: string; ben2: string; cy1: string; dee1: string;
    adaA1: string; adaA2: string; adaB1: string; benA1: string; benB1: string; cyA1: string;
    workerA1: string;
    adaLink1: string; adaLink2: string; benLink1: string; benLink2: string; localLinkA1: string; localLinkA2: string;
  };

  beforeAll(async () => {
    for (const [name, value] of Object.entries(env)) {
      previousEnv[name] = process.env[name];
      process.env[name] = value;
    }
    s1 = await startServer("one");
    s2 = await startServer("two");
    w.admin1 = await instanceAdmin(s1);
    w.admin2 = await instanceAdmin(s2);
    await setGuard(s1, w.admin1, true);
    await setGuard(s2, w.admin2, true);
    w.a1 = await company(s1, "Alder Labs");
    w.a2 = await company(s1, "Aspen Studio");
    w.b1 = await company(s2, "Birch Works");
    w.owner1 = await person(s1, "olu");
    w.owner2 = await person(s2, "olu");
    await member(s1, w.a1, w.owner1, "owner");
    await member(s2, w.b1, w.owner2, "owner");
    w.ada1 = await person(s1, "ada");
    w.ada2 = await person(s2, "ada");
    w.ben1 = await person(s1, "ben");
    w.ben2 = await person(s2, "ben");
    w.cy1 = await person(s1, "cy");
    w.dee1 = await person(s1, "dee");
    for (const userId of [w.ada1, w.ben1, w.cy1, w.dee1]) await member(s1, w.a1, userId);
    await member(s1, w.a2, w.ada1);
    for (const userId of [w.ada2, w.ben2]) await member(s2, w.b1, userId);
    // Dee shares Ada's primary agent in Alder Labs.
    w.adaA1 = await agent(s1, w.a1, "Ada's primary agent", [w.ada1, w.dee1]);
    w.adaA2 = await agent(s1, w.a2, "Ada's primary agent in Aspen", [w.ada1]);
    w.adaB1 = await agent(s2, w.b1, "Ada's primary agent in Birch", [w.ada2]);
    w.benA1 = await agent(s1, w.a1, "Ben's primary agent", [w.ben1]);
    w.benB1 = await agent(s2, w.b1, "Ben's primary agent in Birch", [w.ben2]);
    w.cyA1 = await agent(s1, w.a1, "Cy's primary agent", [w.cy1]);
    w.workerA1 = await agent(s1, w.a1, "Worker");
    w.adaLink1 = await makeLink(s1, w.admin1, w.a1, w.ada1, { server: s2.origin, companyId: w.b1, userId: w.ada2, companyName: "Birch Works" });
    w.adaLink2 = await makeLink(s2, w.admin2, w.b1, w.ada2, { server: s1.origin, companyId: w.a1, userId: w.ada1, companyName: "Alder Labs" });
    w.benLink1 = await makeLink(s1, w.admin1, w.a1, w.ben1, { server: s2.origin, companyId: w.b1, userId: w.ben2, companyName: "Birch Works" });
    w.benLink2 = await makeLink(s2, w.admin2, w.b1, w.ben2, { server: s1.origin, companyId: w.a1, userId: w.ben1, companyName: "Alder Labs" });
    w.localLinkA1 = await makeLink(s1, w.admin1, w.a1, w.ada1, { server: s1.origin, companyId: w.a2, userId: w.ada1, companyName: "Aspen Studio" });
    w.localLinkA2 = await makeLink(s1, w.admin1, w.a2, w.ada1, { server: s1.origin, companyId: w.a1, userId: w.ada1, companyName: "Alder Labs" });
    for (const [s, admin, companyId, linkId] of [
      [s1, w.admin1, w.a1, w.adaLink1], [s2, w.admin2, w.b1, w.adaLink2], [s1, w.admin1, w.a1, w.benLink1],
      [s2, w.admin2, w.b1, w.benLink2], [s1, w.admin1, w.a1, w.localLinkA1], [s1, w.admin1, w.a2, w.localLinkA2],
    ] as const) {
      expect((await adminLink(s, admin, companyId, linkId)).state).toBe("open");
    }
  }, 240_000);

  afterAll(async () => {
    await s1?.stop();
    await s2?.stop();
    for (const [name, value] of Object.entries(previousEnv)) {
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    }
  }, 120_000);

  const sentTexts: string[] = [];
  const delivered: Array<{ from: "s1" | "s2"; messageId: string; companyFrom: string; companyTo: string; linkFrom: string; linkTo: string }> = [];

  it("lists to a primary agent only its own person's links, and nothing to a person with none", async () => {
    const ada = await liveRun(s1, { companyId: w.a1, agentId: w.adaA1, responsibleUserId: w.ada1, keyUserId: w.ada1 });
    const res = await list(s1, ada);
    expect(res.status).toBe(200);
    expect((res.body.links as Array<{ linkId: string }>).map((link) => link.linkId).sort()).toEqual([w.adaLink1, w.localLinkA1].sort());
    expect(res.body.links.find((link: { linkId: string }) => link.linkId === w.adaLink1)).toMatchObject({ peerCompanyLabel: "Birch Works", state: "open" });
    const cy = await liveRun(s1, { companyId: w.a1, agentId: w.cyA1, responsibleUserId: w.cy1, keyUserId: w.cy1 });
    expect((await list(s1, cy)).body).toEqual({ links: [] });
    // The same primary agent, on a run for the other person who shares it, sees that person's links: none.
    const dee = await liveRun(s1, { companyId: w.a1, agentId: w.adaA1, responsibleUserId: w.dee1, keyUserId: w.dee1 });
    expect((await list(s1, dee)).body).toEqual({ links: [] });
  });

  it("lists both routes in the API document a model-driven run searches and calls the API through", async () => {
    // The runner's API search and its generic API call read this document; nothing else lists the operations.
    const ada = await liveRun(s1, { companyId: w.a1, agentId: w.adaA1, responsibleUserId: w.ada1, keyUserId: w.ada1 });
    const res = await request(s1.origin).get("/api/openapi.json").set(ada.headers);
    expect(res.status).toBe(200);
    const paths = res.body.paths as Record<string, Record<string, { requestBody?: unknown }>>;
    expect(Object.keys(paths["/api/agents/me/primary-agent-links"] ?? {})).toContain("get");
    expect(Object.keys(paths["/api/agents/me/primary-agent-links/{linkId}/messages"] ?? {})).toContain("post");
    expect(JSON.stringify(paths["/api/agents/me/primary-agent-links/{linkId}/messages"]?.post?.requestBody ?? null))
      .toMatch(/idempotencyKey/);
  });

  it("delivers one message each way across servers, each as one comment and one wake", async () => {
    const ada = await liveRun(s1, { companyId: w.a1, agentId: w.adaA1, responsibleUserId: w.ada1, keyUserId: w.ada1 });
    const text = "Please list what is open in Birch Works this week.";
    sentTexts.push(text);
    const first = await send(s1, ada, w.adaLink1, { body: text, idempotencyKey: "weekly-ask" });
    expect(first.status, JSON.stringify(first.body)).toBe(201);
    expect(first.body).toMatchObject({ linkId: w.adaLink1, state: "delivered", replayed: false });
    const messageId = first.body.messageId as string;
    delivered.push({ from: "s1", messageId, companyFrom: w.a1, companyTo: w.b1, linkFrom: w.adaLink1, linkTo: w.adaLink2 });

    // Server 2: one thread for Ada, private, hers and her primary agent's, holding one comment that is no person's word.
    const threadId = await threadOf(s2, w.adaLink2);
    expect(threadId).toBeTruthy();
    const [thread] = await s2.db.select().from(issues).where(eq(issues.id, threadId!));
    expect(thread).toMatchObject({ companyId: w.b1, originKind: "primary_agent_link", originId: w.adaLink2, visibility: "private",
      responsibleUserId: w.ada2, assigneeAgentId: w.adaB1, projectId: null, parentId: null, privacyParentIssueId: null });
    const inbound = await threadComments(s2, w.adaLink2);
    expect(inbound).toHaveLength(1);
    expect(inbound[0]).toMatchObject({ body: text, authorType: "agent", authorUserId: null, authorAgentId: null, createdByRunId: null });
    expect(marker(inbound[0]!)).toMatchObject({ messageId, direction: "inbound" });
    const inboundWakes = await wakes(s2, w.adaB1);
    expect(inboundWakes).toHaveLength(1);
    expect(inboundWakes[0]!.payload).toMatchObject({ issueId: threadId, commentId: inbound[0]!.id, messageId });

    // Ada reads her thread; another signed-in member, even the company's owner, does not.
    expect((await request(s2.origin).get(`/api/issues/${threadId}`).set(asPerson(w.ada2))).status).toBe(200);
    expect((await request(s2.origin).get(`/api/issues/${threadId}`).set(asPerson(w.ben2))).status).not.toBe(200);
    expect((await request(s2.origin).get(`/api/issues/${threadId}`).set(asPerson(w.owner2))).status).not.toBe(200);

    // The woken primary agent answers from its thread.
    const birch = await liveRun(s2, { companyId: w.b1, agentId: w.adaB1, responsibleUserId: w.ada2, keyUserId: w.ada2, task: { existingIssueId: threadId! } });
    const answerText = "Two open tasks: the March invoice and the new hire's laptop.";
    sentTexts.push(answerText);
    const answer = await send(s2, birch, w.adaLink2, { body: answerText, idempotencyKey: "weekly-answer", inReplyToMessageId: messageId });
    expect(answer.status, JSON.stringify(answer.body)).toBe(201);
    expect(answer.body).toMatchObject({ linkId: w.adaLink2, threadIssueId: threadId, state: "delivered", replayed: false });
    delivered.push({ from: "s2", messageId: answer.body.messageId, companyFrom: w.b1, companyTo: w.a1, linkFrom: w.adaLink2, linkTo: w.adaLink1 });

    // Server 1: Ada's thread there holds her primary agent's own copy and the answer, and her primary agent woke once.
    const back = await threadComments(s1, w.adaLink1);
    expect(back.map((comment) => [comment.body, marker(comment)?.direction])).toEqual([[text, "outbound"], [answerText, "inbound"]]);
    expect(marker(back[1]!)).toMatchObject({ messageId: answer.body.messageId, inReplyToMessageId: messageId });
    expect(back[1]).toMatchObject({ authorType: "agent", authorUserId: null, authorAgentId: null, createdByRunId: null });
    expect(await wakes(s1, w.adaA1)).toHaveLength(1);
    expect((await threadComments(s2, w.adaLink2)).map((comment) => comment.body)).toEqual([text, answerText]);
  });

  it("makes nothing new for a repeated key, and refuses the same key with other text", async () => {
    const ada = await liveRun(s1, { companyId: w.a1, agentId: w.adaA1, responsibleUserId: w.ada1, keyUserId: w.ada1 });
    const text = "Is the March invoice paid?";
    sentTexts.push(text);
    const first = await send(s1, ada, w.adaLink1, { body: text, idempotencyKey: "invoice-check" });
    expect(first.status, JSON.stringify(first.body)).toBe(201);
    delivered.push({ from: "s1", messageId: first.body.messageId, companyFrom: w.a1, companyTo: w.b1, linkFrom: w.adaLink1, linkTo: w.adaLink2 });
    const before = { comments: (await threadComments(s2, w.adaLink2)).length, wakes: (await wakes(s2, w.adaB1)).length };
    const again = await send(s1, ada, w.adaLink1, { body: text, idempotencyKey: "invoice-check" });
    expect(again.status).toBe(200);
    expect(again.body).toMatchObject({ messageId: first.body.messageId, commentId: first.body.commentId, state: "delivered", replayed: true });
    const other = await send(s1, ada, w.adaLink1, { body: "Is the April invoice paid?", idempotencyKey: "invoice-check" });
    expect(other.status).toBe(409);
    expect(other.body.code).toBe("idempotency_conflict");
    expect({ comments: (await threadComments(s2, w.adaLink2)).length, wakes: (await wakes(s2, w.adaB1)).length }).toEqual(before);
    expect((await threadComments(s2, w.adaLink2)).filter((comment) => comment.body.includes("April"))).toEqual([]);
  });

  it("keeps a message not confirmed while the other server is down, and delivers it once with the same id when it is back", async () => {
    const ada = await liveRun(s1, { companyId: w.a1, agentId: w.adaA1, responsibleUserId: w.ada1, keyUserId: w.ada1 });
    const text = "When you can: who signs the laptop order?";
    sentTexts.push(text);
    await s2.close();
    let waiting;
    try {
      waiting = await send(s1, ada, w.adaLink1, { body: text, idempotencyKey: "laptop-signer" });
    } finally {
      await s2.reopen();
    }
    expect(waiting.status, JSON.stringify(waiting.body)).toBe(201);
    expect(waiting.body).toMatchObject({ state: "not_confirmed", replayed: false });
    expect((await threadComments(s2, w.adaLink2)).filter((comment) => comment.body === text)).toEqual([]);
    const wakesBefore = (await wakes(s2, w.adaB1)).length;
    const retried = await send(s1, ada, w.adaLink1, { body: text, idempotencyKey: "laptop-signer" });
    expect(retried.status).toBe(200);
    expect(retried.body).toMatchObject({ messageId: waiting.body.messageId, state: "delivered", replayed: true });
    delivered.push({ from: "s1", messageId: waiting.body.messageId, companyFrom: w.a1, companyTo: w.b1, linkFrom: w.adaLink1, linkTo: w.adaLink2 });
    const arrived = (await threadComments(s2, w.adaLink2)).filter((comment) => comment.body === text);
    expect(arrived).toHaveLength(1);
    expect(marker(arrived[0]!)?.messageId).toBe(waiting.body.messageId);
    expect((await wakes(s2, w.adaB1)).length).toBe(wakesBefore + 1);
  });

  it("never delivers a message that waited through a stop it did not hear about", async () => {
    const ada = await liveRun(s1, { companyId: w.a1, agentId: w.adaA1, responsibleUserId: w.ada1, keyUserId: w.ada1 });
    // The sender's own company setting goes off and on while the message waits: the wait ends with it.
    const ownStopText = "Waiting through our own pause.";
    await s2.close();
    let ownStop;
    try {
      ownStop = await send(s1, ada, w.adaLink1, { body: ownStopText, idempotencyKey: "own-pause" });
      expect(ownStop.body.state).toBe("not_confirmed");
      await setCompanySetting(s1, w.owner1, w.a1, false);
    } finally {
      await s2.reopen();
    }
    await setCompanySetting(s1, w.owner1, w.a1, true);
    const ownRetry = await send(s1, ada, w.adaLink1, { body: ownStopText, idempotencyKey: "own-pause" });
    expect(ownRetry.body).toMatchObject({ messageId: ownStop.body.messageId, state: "cancelled" });

    // The receiving company's setting goes off and on while neither server can reach the other, so its notice is lost.
    const missedText = "Waiting through their pause.";
    await s2.close();
    let missed;
    try {
      missed = await send(s1, ada, w.adaLink1, { body: missedText, idempotencyKey: "their-pause" });
      expect(missed.body.state).toBe("not_confirmed");
      await s1.close();
      try {
        await setCompanySetting(s2, w.owner2, w.b1, false);
        await setCompanySetting(s2, w.owner2, w.b1, true);
      } finally {
        await s1.reopen();
      }
    } finally {
      await s2.reopen();
    }
    const missedRetry = await send(s1, ada, w.adaLink1, { body: missedText, idempotencyKey: "their-pause" });
    expect(missedRetry.body).toMatchObject({ messageId: missed.body.messageId, state: "refused" });
    expect((await threadComments(s2, w.adaLink2)).filter((comment) => [ownStopText, missedText].includes(comment.body))).toEqual([]);

    // A new message after both pauses is delivered.
    const afterText = "Both pauses are over.";
    sentTexts.push(afterText);
    const after = await send(s1, ada, w.adaLink1, { body: afterText, idempotencyKey: "after-pauses" });
    expect(after.body, JSON.stringify(after.body)).toMatchObject({ state: "delivered" });
    delivered.push({ from: "s1", messageId: after.body.messageId, companyFrom: w.a1, companyTo: w.b1, linkFrom: w.adaLink1, linkTo: w.adaLink2 });
  });

  it("settles a waiting message at once when the other server confirms a new generation", async () => {
    const ada = await liveRun(s1, { companyId: w.a1, agentId: w.adaA1, responsibleUserId: w.ada1, keyUserId: w.ada1 });
    const text = "Waiting while their setting turns off and on.";
    await s2.close();
    let waiting;
    try {
      waiting = await send(s1, ada, w.adaLink1, { body: text, idempotencyKey: "their-restart" });
      expect(waiting.body.state).toBe("not_confirmed");
      await setCompanySetting(s2, w.owner2, w.b1, false);
    } finally {
      await s2.reopen();
    }
    // Turning it on again ends with a hello at server 2's new generation, which server 1 confirms.
    await setCompanySetting(s2, w.owner2, w.b1, true);
    // No replay and no retry: the waiting message has already ended on the sender's own record.
    const settled = (await audit(s1, w.admin1, w.a1, w.adaLink1)).events
      .filter((event) => event.messageId === waiting.body.messageId && event.event === "message_sent");
    expect(settled.map((event) => [event.result, event.reason])).toEqual([["cancelled", "peer_generation_changed"]]);
    const copy = (await threadComments(s1, w.adaLink1)).find((comment) => marker(comment)?.messageId === waiting.body.messageId);
    expect(marker(copy!)).toMatchObject({ state: "cancelled", reason: "peer_generation_changed" });
    expect((await threadComments(s2, w.adaLink2)).filter((comment) => comment.body === text)).toEqual([]);
  });

  it("refuses every worker, another person's primary agent, a run for another person and a private source", async () => {
    const before = (await threadComments(s2, w.adaLink2)).length;
    const attempt = async (run: Run, linkId = w.adaLink1) => {
      const res = await send(s1, run, linkId, { body: "Send this across for me.", idempotencyKey: randomUUID() });
      return [res.status, res.body.code];
    };
    const workerForAda = await liveRun(s1, { companyId: w.a1, agentId: w.workerA1, responsibleUserId: w.ada1, keyUserId: w.ada1 });
    const workerForBen = await liveRun(s1, { companyId: w.a1, agentId: w.workerA1, responsibleUserId: w.ben1, keyUserId: w.ben1 });
    const workerForNobody = await liveRun(s1, { companyId: w.a1, agentId: w.workerA1, responsibleUserId: null, keyUserId: w.ada1 });
    const bensPrimary = await liveRun(s1, { companyId: w.a1, agentId: w.benA1, responsibleUserId: w.ben1, keyUserId: w.ben1 });
    const cysPrimary = await liveRun(s1, { companyId: w.a1, agentId: w.cyA1, responsibleUserId: w.cy1, keyUserId: w.cy1 });
    // Ben's primary agent put a public task of Ben's on Ada's primary agent, asking it to send to Ada's other company.
    const askedByBen = await liveRun(s1, { companyId: w.a1, agentId: w.adaA1, responsibleUserId: w.ben1, keyUserId: w.ada1,
      task: { responsibleUserId: w.ben1 } });
    // Dee shares Ada's primary agent; a run for Dee cannot use Ada's link.
    const forDee = await liveRun(s1, { companyId: w.a1, agentId: w.adaA1, responsibleUserId: w.dee1, keyUserId: w.dee1 });
    // A private task of Ada's that Ada also shared with Ben: its work is not hers alone, so it stays here.
    const privateTask = await liveRun(s1, { companyId: w.a1, agentId: w.adaA1, responsibleUserId: w.ada1, keyUserId: w.ada1,
      task: { visibility: "private" } });
    await s1.db.insert(issueAccessGrants).values({ issueId: privateTask.issueId, subjectType: "user", subjectId: w.ben1,
      source: "explicit", grantedByUserId: w.ada1 });
    expect({
      workerForAda: await attempt(workerForAda),
      workerForBen: await attempt(workerForBen),
      workerForNobody: await attempt(workerForNobody),
      bensPrimary: await attempt(bensPrimary),
      cysPrimary: await attempt(cysPrimary),
      askedByBen: await attempt(askedByBen),
      forDee: await attempt(forDee),
      privateTask: await attempt(privateTask),
    }).toEqual({
      workerForAda: [403, "not_a_primary_agent"],
      workerForBen: [403, "not_a_primary_agent"],
      workerForNobody: [403, "not_a_primary_agent"],
      bensPrimary: [403, "not_link_person"],
      cysPrimary: [403, "not_link_person"],
      askedByBen: [403, "responsible_person_mismatch"],
      forDee: [403, "responsible_person_mismatch"],
      privateTask: [403, "source_private"],
    });
    expect((await threadComments(s2, w.adaLink2)).length).toBe(before);
  });

  it("refuses a send while the guard is off or the kill switch is on, as a paused link", async () => {
    const ada = await liveRun(s1, { companyId: w.a1, agentId: w.adaA1, responsibleUserId: w.ada1, keyUserId: w.ada1 });
    await setGuard(s1, w.admin1, false);
    const guardOff = await send(s1, ada, w.adaLink1, { body: "Sent while links are off.", idempotencyKey: "guard-off" });
    await setGuard(s1, w.admin1, true);
    await setKillSwitch(s1, w.admin1, true);
    const killSwitch = await send(s1, ada, w.adaLink1, { body: "Sent while links are stopped.", idempotencyKey: "kill-switch" });
    await setKillSwitch(s1, w.admin1, false);
    expect([guardOff.status, guardOff.body.code, killSwitch.status, killSwitch.body.code]).toEqual([409, "link_paused", 409, "link_paused"]);
    expect((await threadComments(s2, w.adaLink2)).filter((comment) => comment.body.startsWith("Sent while links"))).toEqual([]);
    // Back on: the same link delivers again.
    const text = "Links are back on.";
    sentTexts.push(text);
    const back = await send(s1, ada, w.adaLink1, { body: text, idempotencyKey: "back-on" });
    expect(back.body, JSON.stringify(back.body)).toMatchObject({ state: "delivered" });
    delivered.push({ from: "s1", messageId: back.body.messageId, companyFrom: w.a1, companyTo: w.b1, linkFrom: w.adaLink1, linkTo: w.adaLink2 });
  });

  it("delivers between two companies on one server the same way", async () => {
    const ada = await liveRun(s1, { companyId: w.a1, agentId: w.adaA1, responsibleUserId: w.ada1, keyUserId: w.ada1 });
    const text = "Aspen: please send me the studio schedule.";
    sentTexts.push(text);
    const res = await send(s1, ada, w.localLinkA1, { body: text, idempotencyKey: "studio-schedule" });
    expect(res.status, JSON.stringify(res.body)).toBe(201);
    expect(res.body).toMatchObject({ state: "delivered", replayed: false });
    delivered.push({ from: "s1", messageId: res.body.messageId, companyFrom: w.a1, companyTo: w.a2, linkFrom: w.localLinkA1, linkTo: w.localLinkA2 });
    const arrived = await threadComments(s1, w.localLinkA2);
    expect(arrived.map((comment) => [comment.body, marker(comment)?.direction, comment.companyId])).toEqual([[text, "inbound", w.a2]]);
    const localWakes = await wakes(s1, w.adaA2);
    expect(localWakes).toHaveLength(1);
    expect(localWakes[0]!.payload).toMatchObject({ issueId: await threadOf(s1, w.localLinkA2), messageId: res.body.messageId });
  });

  it("shows the person their thread and the work its messages started", async () => {
    const res = await request(s2.origin).get(`/api/companies/${w.b1}/primary-agent-links/me`).set(asPerson(w.ada2));
    expect(res.status).toBe(200);
    const mine = (res.body.links as Array<{ id: string; threadIssueId: string | null; runningWork: unknown }>).find((link) => link.id === w.adaLink2);
    expect(mine?.threadIssueId).toBe(await threadOf(s2, w.adaLink2));
    expect(Array.isArray(mine?.runningWork)).toBe(true);
  });

  it("refuses a message longer than the limit before anything is written or sent", async () => {
    const ada = await liveRun(s1, { companyId: w.a1, agentId: w.adaA1, responsibleUserId: w.ada1, keyUserId: w.ada1 });
    const count = async (s: TestServer) => Number((await s.db.execute(sql`select
      (select count(*) from issue_comments) + (select count(*) from primary_agent_link_audit_events)
      + (select count(*) from primary_agent_link_messages) as n`))[0]!.n);
    const before = { s1: await count(s1), s2: await count(s2) };
    // One character over the shared limit of 20,000.
    const res = await send(s1, ada, w.adaLink1, { body: "y".repeat(20_001), idempotencyKey: "too-long" });
    expect([res.status, res.body.code]).toEqual([413, "message_too_long"]);
    expect(JSON.stringify(res.body)).not.toContain("yyyyyyyyyy");
    expect({ s1: await count(s1), s2: await count(s2) }).toEqual(before);
  });

  it("stops asking for a wake it could not get once its lifetime is over, and settles it once", async () => {
    // A message server 1 received a day and more ago, whose wake was never asked.
    const received = (await threadComments(s1, w.adaLink1)).find((comment) => marker(comment)?.direction === "inbound")!;
    const messageId = randomUUID();
    const wakeRequestId = randomUUID();
    await s1.db.execute(sql`insert into primary_agent_link_messages (company_id, link_id, direction, message_id, body_sha256,
      comment_id, state, wake_state, wake_request_id, created_at, settled_at) values (${w.a1}, ${w.adaLink1}, 'inbound',
      ${messageId}, ${"0".repeat(64)}, ${received.id}, 'delivered', 'pending', ${wakeRequestId},
      now() - interval '25 hours', now() - interval '25 hours')`);
    // A new message makes the server's delivery work run, and it reconciles every wake still owed.
    const ada = await liveRun(s1, { companyId: w.a1, agentId: w.adaA1, responsibleUserId: w.ada1, keyUserId: w.ada1 });
    const text = "A new message after a long quiet.";
    sentTexts.push(text);
    const nudge = await send(s1, ada, w.adaLink1, { body: text, idempotencyKey: "after-quiet" });
    expect(nudge.body).toMatchObject({ state: "delivered" });
    delivered.push({ from: "s1", messageId: nudge.body.messageId, companyFrom: w.a1, companyTo: w.b1, linkFrom: w.adaLink1, linkTo: w.adaLink2 });
    await expect.poll(async () => (await s1.db.execute(sql`select wake_state, reason from primary_agent_link_messages
      where message_id = ${messageId}`))[0], { timeout: 30_000 }).toMatchObject({ wake_state: "skipped", reason: "wake_expired" });
    const settled = (await audit(s1, w.admin1, w.a1, w.adaLink1)).events.filter((event) => event.messageId === messageId);
    expect(settled.map((event) => [event.event, event.result])).toEqual([["message_attempt", "wake_expired"]]);
    expect(await s1.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeRequestId))).toEqual([]);
  });

  it("keeps only a known code from the other server's answer, never its text", async () => {
    const prose = `not a code\nsecond line ${"x".repeat(600)}`;
    // A server at the other end that answers a message with free text where its code should be.
    const peer = createServer((req, res) => {
      let raw = "";
      req.on("data", (chunk) => { raw += chunk; });
      req.on("end", () => {
        let kind = "";
        try { kind = JSON.parse(raw).kind; } catch { kind = ""; }
        res.setHeader("content-type", "application/json");
        if (kind === "hello") { res.end(JSON.stringify({ ok: true, state: "open", generation: 0 })); return; }
        res.statusCode = 409;
        res.end(JSON.stringify({ code: prose, error: prose }));
      });
    });
    peer.listen(0, "127.0.0.1");
    await once(peer, "listening");
    try {
      const peerOrigin = `http://127.0.0.1:${(peer.address() as AddressInfo).port}`;
      const linkId = await makeLink(s1, w.admin1, w.a1, w.ada1, { server: peerOrigin, companyId: randomUUID(), userId: "ada-elsewhere", companyName: "Elsewhere Ltd" });
      expect((await adminLink(s1, w.admin1, w.a1, linkId)).state).toBe("open");
      const ada = await liveRun(s1, { companyId: w.a1, agentId: w.adaA1, responsibleUserId: w.ada1, keyUserId: w.ada1 });
      const res = await send(s1, ada, linkId, { body: "A message for a server that answers in prose.", idempotencyKey: "prose-answer" });
      expect(res.status).toBe(201);
      expect(JSON.stringify(res.body)).not.toContain("not a code");
      const recorded = await audit(s1, w.admin1, w.a1, linkId);
      expect(recorded.text).not.toContain("not a code");
      expect(recorded.text).not.toContain("xxxxxxxxxx");
      const reasons = recorded.events.filter((event) => event.messageId === res.body.messageId).map((event) => event.reason);
      expect(reasons.length).toBeGreaterThan(0);
      expect(new Set(reasons)).toEqual(new Set(["peer_code_unrecognized"]));
      const copy = (await threadComments(s1, linkId)).find((comment) => marker(comment)?.messageId === res.body.messageId);
      expect(JSON.stringify(copy?.metadata ?? null)).not.toContain("not a code");
    } finally {
      peer.closeAllConnections();
      await new Promise<void>((resolve) => peer.close(() => resolve()));
    }
  });

  it("writes one settlement on each end for each message, matching by message id, with no text", async () => {
    expect(delivered.length).toBeGreaterThan(0);
    const halves = new Map<string, [TestServer, string]>([
      [w.adaLink1, [s1, w.admin1]], [w.adaLink2, [s2, w.admin2]], [w.localLinkA1, [s1, w.admin1]], [w.localLinkA2, [s1, w.admin1]],
    ]);
    const companyOf = new Map([[w.adaLink1, w.a1], [w.adaLink2, w.b1], [w.localLinkA1, w.a1], [w.localLinkA2, w.a2]]);
    for (const message of delivered) {
      const [fromServer, fromAdmin] = halves.get(message.linkFrom)!;
      const [toServer, toAdmin] = halves.get(message.linkTo)!;
      const sent = await audit(fromServer, fromAdmin, companyOf.get(message.linkFrom)!, message.linkFrom);
      const received = await audit(toServer, toAdmin, companyOf.get(message.linkTo)!, message.linkTo);
      expect(sent.events.filter((event) => event.event === "message_sent" && event.messageId === message.messageId)
        .map((event) => [event.direction, event.result])).toEqual([["outbound", "delivered"]]);
      const settled = received.events.filter((event) => event.event === "message_received" && event.messageId === message.messageId);
      expect(settled.map((event) => [event.direction, event.result])).toEqual([["inbound", "delivered"]]);
      expect(settled[0]!.wakeRequestId).toBeTruthy();
      for (const text of sentTexts) {
        expect(sent.text).not.toContain(text);
        expect(received.text).not.toContain(text);
      }
    }
  });
});
