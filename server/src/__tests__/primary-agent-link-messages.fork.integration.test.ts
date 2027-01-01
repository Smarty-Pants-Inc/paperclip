// test-budget:allow-standalone-db: two servers in one process, each with its own embedded database and 127.0.0.1 listener, talking real HTTP
//
// Messages between one person's primary agents in two companies, on two servers and on one. Everything is driven
// through the servers' own entry points: an instance admin signs in to make the links and turn the switches, the
// person signs in to read their thread, and each primary agent calls the message routes with its own key on a live,
// task-bound run. What each server stored is read back from its own database and routes.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq, isNull, sql } from "drizzle-orm";
import request from "supertest";
import { afterAll, afterEach, beforeAll, describe, expect, it, onTestFinished, vi } from "vitest";
import {
  agentApiKeys, agentTaskSessions, agentWakeupRequests, agents, channelAccessMembers, channels, companies, companyMemberships, createDb, heartbeatRuns,
  instanceSettings, instanceUserRoles, issueAccessGrants, issueComments, issues, primaryAgentLinkMessages, primaryAgentLinks,
  primaryAgentLinkAuditEvents, userCompanyPreferences, type Db,
} from "@paperclipai/db";
import { renderPaperclipWakePrompt } from "@paperclipai/adapter-utils/server-utils";
import { PRIMARY_AGENT_LINK_MESSAGE_WAKE_REASON } from "@paperclipai/shared";
import { createApp } from "../app.js";
import { createBetterAuthHandler, createBetterAuthInstance, resolveBetterAuthSession } from "../auth/better-auth.js";
import type { Config } from "../config.js";
import { aiConnectionService } from "../services/ai-connections.js";
import { createDecisionWakeOriginAgent } from "../services/decision-wakeup.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { recoveryService } from "../services/recovery/service.js";
import { loadPrimaryAgentLinkGuidance } from "../services/primary-agent-link-guidance.js";
import { sendPrimaryAgentLinkMessage, startPrimaryAgentLinkMessageWork } from "../services/primary-agent-link-messages.js";
import { createRunOutputSecretStore } from "../services/run-secret-redaction.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const env = {
  PAPERCLIP_PRIMARY_AGENT_LINKS_ALLOW_INSECURE_LOOPBACK: "true",
  PAPERCLIP_AGENT_JWT_SECRET: randomUUID(),
  BETTER_AUTH_SECRET: randomBytes(32).toString("hex"),
  // Disposable databases: many different people sign up on the same loopback listener.
  PAPERCLIP_AUTH_RATE_LIMIT_ENABLED: "false",
  PAPERCLIP_SECRETS_MASTER_KEY: randomBytes(32).toString("hex"),
} as const;

type TestServer = {
  name: string;
  db: Db;
  app: Awaited<ReturnType<typeof createApp>>;
  origin: string;
  dropNextStatement(): void;
  beforeAnswer(hook: ((kind: string) => Promise<boolean | "page">) | null): void;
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
    const auth = createBetterAuthInstance(db, { deploymentMode: "authenticated", deploymentExposure: "private", authBaseUrlMode: "explicit",
      authPublicBaseUrl: origin, authDisableSignUp: false } as Config, [origin]);
    const app = await createApp(db, {
      uiMode: "none", serverPort: port, bindHost: "127.0.0.1", allowedHostnames: ["127.0.0.1"],
      deploymentMode: "authenticated", deploymentExposure: "private", authReady: true, companyDeletionEnabled: false,
      authPublicBaseUrl: origin, managedPluginAutoInstall: [], serverMetricsEnabled: false,
      storageService: createStorageService(createLocalDiskStorageProvider(directory)),
      decisionServiceOptions: { wakeOriginAgent: createDecisionWakeOriginAgent(heartbeatService(db).wakeup) },
      betterAuthHandler: createBetterAuthHandler(auth), resolveSession: (req) => resolveBetterAuthSession(auth, req),
    });
    await app.locals.bundledPluginsStartup;
    // A test may look at an exchange call's answer before it leaves, and cut it off (true) or put a proxy's own page in its place.
    let beforeAnswer: ((kind: string) => Promise<boolean | "page">) | null = null;
    let dropStatement = false;
    const handle = (req: IncomingMessage, res: ServerResponse) => {
      // Like a proxy stripping a header. The exchange itself must refuse the request.
      if (dropStatement && req.headers["paperclip-primary-agent-link-assertion"]) {
        delete req.headers["paperclip-primary-agent-link-assertion"];
        dropStatement = false;
      }
      const statement = req.headers["paperclip-primary-agent-link-assertion"];
      if (beforeAnswer && typeof statement === "string") {
        const kind = JSON.parse(Buffer.from(statement.split(".")[1]!, "base64url").toString()).kind as string;
        const end = res.end.bind(res) as (...args: unknown[]) => ServerResponse;
        res.end = ((...args: unknown[]) => {
          void beforeAnswer!(kind).then((cut) => {
            if (cut === "page") {
              res.statusCode = 403;
              for (const name of res.getHeaderNames()) res.removeHeader(name);
              res.setHeader("content-type", "text/html");
              end("<html><body>Blocked by the proxy</body></html>");
            } else if (cut) res.destroy();
            else end(...args);
          });
          return res;
        }) as typeof res.end;
      }
      app(req, res);
    };
    http.on("request", handle);
    const closeHttp = async () => {
      if (!http.listening) return;
      http.closeAllConnections();
      await new Promise<void>((resolve) => http.close(() => resolve()));
    };
    return {
      name, db, app, origin,
      dropNextStatement() { dropStatement = true; },
      beforeAnswer(hook) { beforeAnswer = hook; },
      close: closeHttp,
      async reopen() {
        if (http.listening) return;
        http = createServer(handle);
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

  // ---- Made-up people sign up on the server itself; companies and agents are written as the product's hiring would leave them ----

  /** Each person's own signed-in browser: the session cookie that the server gave them at their sign-up. */
  const browsers = new Map<string, string>();
  async function person(s: TestServer, label: string) {
    const res = await request(s.app).post("/api/auth/sign-up/email").set("origin", s.origin)
      .send({ name: label, email: `${label}-${randomUUID()}@example.test`, password: randomUUID() });
    expect(res.status, res.text).toBe(200);
    browsers.set(res.body.user.id, (res.get("set-cookie") ?? []).map((cookie) => cookie.split(";")[0]).join("; "));
    return res.body.user.id as string;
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
  const asPerson = (userId: string) => ({ cookie: browsers.get(userId)!, origin: "http://localhost:3100" });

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
    (comment.metadata as { primaryAgentLink?: { messageId?: string; direction?: string; inReplyToMessageId?: string | null;
      senderCompanyId?: string; senderUserId?: string; senderAgentId?: string | null } } | null)?.primaryAgentLink;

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

  const pin = {} as {
    gina1: string; gina2: string; ginaA1: string; ginaB1: string; link1: string; link2: string; threadId: string;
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

  afterEach(async () => {
    // A link wake and a direct wakeup both run the agent in the background; a failed run's release tail
    // queues its recovery before its execution promise settles. Await that work here so the next case
    // counts settled runs and afterAll never closes the database under a live execution.
    await heartbeatService(s2.db).drainActiveRunExecutions();
  });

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

  it("pins a run started by a received link message to the linking person and marks the sender", async () => {
    const gina1 = await person(s1, "gina");
    const gina2 = await person(s2, "gina");
    await member(s1, w.a1, gina1);
    await member(s2, w.b1, gina2);
    const ginaA1 = await agent(s1, w.a1, "Gina's primary agent", [gina1]);
    const ginaB1 = await agent(s2, w.b1, "Gina's primary agent", [gina2]);
    await s2.db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 10 } } })
      .where(eq(agents.id, ginaB1));
    const link1 = await makeLink(s1, w.admin1, w.a1, gina1, { server: s2.origin, companyId: w.b1, userId: gina2, companyName: "Birch Works" });
    const link2 = await makeLink(s2, w.admin2, w.b1, gina2, { server: s1.origin, companyId: w.a1, userId: gina1, companyName: "Alder Labs" });
    expect((await adminLink(s1, w.admin1, w.a1, link1)).state).toBe("open");
    expect((await adminLink(s2, w.admin2, w.b1, link2)).state).toBe("open");

    const sender = await liveRun(s1, { companyId: w.a1, agentId: ginaA1, responsibleUserId: gina1, keyUserId: gina1 });
    const text = "Please check the shared calendar.";
    const res = await send(s1, sender, link1, { body: text, idempotencyKey: "pin-person" });
    expect(res.status, JSON.stringify(res.body)).toBe(201);
    expect(res.body).toMatchObject({ state: "delivered", replayed: false });
    const messageId = res.body.messageId as string;
    const threadId = await threadOf(s2, link2);
    expect(threadId).toBeTruthy();
    Object.assign(pin, { gina1, gina2, ginaA1, ginaB1, link1, link2, threadId: threadId! });
    const [thread] = await s2.db.select().from(issues).where(eq(issues.id, threadId!));
    expect(thread).toMatchObject({ responsibleUserId: gina2, assigneeAgentId: ginaB1 });

    const wake = (await wakes(s2, ginaB1)).find((row) => (row.payload as { messageId?: string }).messageId === messageId)!;
    expect(wake).toBeTruthy();
    await expect.poll(async () => (await s2.db.select({ runId: agentWakeupRequests.runId })
      .from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake.id)))[0]?.runId, { timeout: 30_000 }).toBeTruthy();
    const receipt = (await s2.db.select({ runId: agentWakeupRequests.runId })
      .from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake.id)))[0]!;
    const [run] = await s2.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, receipt.runId!));
    expect(run).toMatchObject({ agentId: ginaB1, issueId: threadId, responsibleUserId: gina2 });
    expect(run!.contextSnapshot).toMatchObject({
      responsibleUserId: gina2, wakeReason: PRIMARY_AGENT_LINK_MESSAGE_WAKE_REASON,
    });
    await expect.poll(async () => (await s2.db.select({ status: heartbeatRuns.status }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, receipt.runId!)))[0]?.status, { timeout: 30_000 })
      .not.toMatch(/^(queued|running)$/);

    // A stale task person, another member's comment and a caller-supplied context identity do not override the link's.
    const directIssueId = randomUUID();
    await s2.db.insert(issues).values({ id: directIssueId, companyId: w.b1, issueNumber: 9900 + issueCounter++,
      identifier: `DIRECT-${directIssueId.slice(0, 6)}`, title: "Stale person on the thread", status: "todo",
      workMode: "standard", assigneeAgentId: ginaB1, visibility: "private", responsibleUserId: w.ben2 });
    await s2.db.update(issues).set({ responsibleUserId: w.ben2 }).where(eq(issues.id, threadId!));
    const benComment = randomUUID();
    await s2.db.insert(issueComments).values({ id: benComment, companyId: w.b1, issueId: directIssueId, authorType: "user",
      authorUserId: w.ben2, body: "Ben wrote here." });
    const wakeRequestId = randomUUID();
    const directMessageId = randomUUID();
    const idempotencyKey = `pin-direct-${randomUUID()}`;
    const direct = await heartbeatService(s2.db).wakeup(ginaB1, {
      source: "automation", triggerDetail: "system", reason: PRIMARY_AGENT_LINK_MESSAGE_WAKE_REASON,
      payload: { issueId: directIssueId, linkId: link2, messageId: directMessageId },
      contextSnapshot: { issueId: directIssueId, wakeReason: PRIMARY_AGENT_LINK_MESSAGE_WAKE_REASON,
        responsibleUserId: w.ben2, wakeCommentIds: [benComment], wakeCommentId: benComment },
      idempotencyKey, requestedByActorType: "system", requestedByActorId: "primary-agent-link",
      allowRunCoalescing: false,
      durablePrimaryAgentLinkRequest: { id: wakeRequestId, companyId: w.b1, agentId: ginaB1, issueId: directIssueId,
        linkId: link2, messageId: directMessageId, responsibleUserId: gina2, idempotencyKey, requestedAt: new Date() },
    });
    expect(direct).toMatchObject({ agentId: ginaB1, responsibleUserId: gina2 });
    const [directRun] = await s2.db.select().from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, (direct as { id: string }).id));
    expect(directRun).toMatchObject({ responsibleUserId: gina2 });
    expect(directRun!.contextSnapshot).toMatchObject({ responsibleUserId: gina2 });
  });

  it("tells the woken agent how its answer gets back, and tells every person's agent in their chat where links are listed, the same with a link or without", async () => {
    const promptOf = async (s: TestServer, issueId: string, agentId: string) => (await s.db.select({ context: heartbeatRuns.contextSnapshot })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.agentId, agentId))).orderBy(heartbeatRuns.createdAt))
      .map((run) => String((run.context as Record<string, unknown> | null)?.paperclipTaskMarkdown ?? ""));
    // The person's own chat with their primary agent, as the server makes it.
    const chatOf = async (s: TestServer, companyId: string, userId: string, agentId: string) => (await issueService(s.db).create(companyId, {
      title: "Chat", assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: userId, conversationState: "waiting", status: "in_review",
      responsibleUserId: userId, trustExplicitResponsibleUserId: true,
    } as Parameters<ReturnType<typeof issueService>["create"]>[1])).id;
    const ida1 = await person(s1, "ida"), ida2 = await person(s2, "ida");
    await member(s1, w.a1, ida1); await member(s2, w.b1, ida2);
    const idaA1 = await agent(s1, w.a1, "Ida's primary agent", [ida1]), idaB1 = await agent(s2, w.b1, "Ida's primary agent", [ida2]);
    for (const [s, id] of [[s1, idaA1], [s2, idaB1]] as const) await s.db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true } } }).where(eq(agents.id, id));
    const link1 = await makeLink(s1, w.admin1, w.a1, ida1, { server: s2.origin, companyId: w.b1, userId: ida2, companyName: "Birch Works" });
    const link2 = await makeLink(s2, w.admin2, w.b1, ida2, { server: s1.origin, companyId: w.a1, userId: ida1, companyName: "Alder Labs" });
    const chat1 = await chatOf(s1, w.a1, ida1, idaA1);
    await request(s1.origin).post(`/api/issues/${chat1}/comments`).set(asPerson(ida1)).send({ body: "Ask my other agent for the date.", clientRequestId: randomUUID() }).expect(201);
    await expect.poll(async () => (await promptOf(s1, chat1, idaA1)).at(-1) ?? "", { timeout: 30_000 }).toContain("GET /api/agents/me/primary-agent-links");
    // Others in the company may read this chat's runs: neither the other company's name nor the link stands there.
    expect((await promptOf(s1, chat1, idaA1)).at(-1)).not.toContain("Birch Works");
    expect((await promptOf(s1, chat1, idaA1)).at(-1)).not.toContain(link1);

    const asks = await liveRun(s1, { companyId: w.a1, agentId: idaA1, responsibleUserId: ida1, keyUserId: ida1, task: { existingIssueId: chat1 } });
    const asked = await send(s1, asks, link1, { body: "Which date did we settle on?", idempotencyKey: "ida-asks" });
    expect(asked.status, JSON.stringify(asked.body)).toBe(201);
    const thread2 = (await threadOf(s2, link2))!, thread1 = (await threadOf(s1, link1))!;
    await expect.poll(async () => (await promptOf(s2, thread2, idaB1)).at(-1) ?? "", { timeout: 30_000 }).toContain(`/api/agents/me/primary-agent-links/${link2}/messages`);
    expect((await promptOf(s2, thread2, idaB1)).at(-1)).toContain(asked.body.messageId);

    // Neither side starts an assignment run for a thread no person wrote in; an ordinary new task of the same agent gets one.
    const ordinary = randomUUID();
    await s1.db.insert(issues).values({ id: ordinary, companyId: w.a1, issueNumber: 77_000, identifier: `ORD-${ordinary.slice(0, 6)}`, title: "Ordinary", status: "todo",
      workMode: "standard", assigneeAgentId: idaA1, visibility: "open", responsibleUserId: ida1 });
    await s1.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, asks.runId));
    const dispatched: string[] = [];
    const enqueueWakeup = async (_agentId: string, wake: { payload?: { issueId?: string } }) => { dispatched.push(wake.payload?.issueId ?? ""); return null; };
    await recoveryService(s1.db, { enqueueWakeup } as never).reconcileStrandedAssignedIssues({ companyId: w.a1 } as never);
    expect(dispatched).toContain(ordinary);
    expect(dispatched).not.toContain(thread1);
    expect((await s1.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, thread1))).length).toBe(0);
    // No program stands behind this agent, so its run fails and may be taken up again; only first runs count here.
    expect((await s2.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.issueId, thread2), isNull(heartbeatRuns.retryOfRunId))))
      .map((run) => (run.contextSnapshot as Record<string, unknown>).wakeReason)).toEqual([PRIMARY_AGENT_LINK_MESSAGE_WAKE_REASON]);

    // The answer comes back and wakes the asking side; its agent says it in the thread, and cannot copy it to the chat others may read.
    const answers = await liveRun(s2, { companyId: w.b1, agentId: idaB1, responsibleUserId: ida2, keyUserId: ida2, task: { existingIssueId: thread2 } });
    const answer = await send(s2, answers, link2, { body: "The ninth.", idempotencyKey: "ida-answers", inReplyToMessageId: asked.body.messageId });
    expect(answer.status, JSON.stringify(answer.body)).toBe(201);
    await expect.poll(async () => (await promptOf(s1, thread1, idaA1)).at(-1) ?? "", { timeout: 30_000 }).toContain(answer.body.messageId);
    const reads = await liveRun(s1, { companyId: w.a1, agentId: idaA1, responsibleUserId: ida1, keyUserId: ida1, task: { existingIssueId: thread1 } });
    await request(s1.origin).post(`/api/issues/${thread1}/comments`).set(reads.headers).send({ body: "Your other agent says: the ninth." }).expect(201);
    const copied = await request(s1.origin).post("/api/agents/me/chat/messages").set(reads.headers).send({ body: "The ninth.", idempotencyKey: "ida-copies" });
    expect(copied.status, JSON.stringify(copied.body)).toBe(403);

    // Word for word the same for a person without a link; nothing for another agent, for a stopped link's thread, or while links are off.
    const chatIssue = (id: string, agentId: string, userId: string) => ({ companyId: w.a1, agentId, issue: { id, originKind: null, assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: userId } });
    const idas = await loadPrimaryAgentLinkGuidance(s1.db, chatIssue(chat1, idaA1, ida1));
    expect(idas).toContain("lists the links they have");
    expect(idas).toContain("Keys, passwords and other secrets never go over a link.");
    expect(await loadPrimaryAgentLinkGuidance(s1.db, chatIssue(await chatOf(s1, w.a1, w.cy1, w.cyA1), w.cyA1, w.cy1))).toBe(idas);
    expect(await loadPrimaryAgentLinkGuidance(s1.db, chatIssue(randomUUID(), w.workerA1, ida1))).toBeNull();
    const thread = { companyId: w.a1, agentId: idaA1, issue: { id: thread1, originKind: "primary_agent_link", assigneeAgentId: idaA1, conversationAgentId: null, conversationUserId: null } };
    expect(await loadPrimaryAgentLinkGuidance(s1.db, thread)).toContain("Birch Works");
    expect(await loadPrimaryAgentLinkGuidance(s1.db, thread)).toContain("Keys, passwords and other secrets never go over a link.");
    // The thread is private; what an agent saves to memory, others in the company find.
    expect(await loadPrimaryAgentLinkGuidance(s1.db, thread)).toContain("or into memory, also when a memory tool asks you to save");
    await request(s1.origin).post(`/api/companies/${w.a1}/primary-agent-links/me/${link1}/stop`).set(asPerson(ida1)).send({}).expect(200);
    expect(await loadPrimaryAgentLinkGuidance(s1.db, thread)).toBeNull();
    expect(await loadPrimaryAgentLinkGuidance(s1.db, chatIssue(chat1, idaA1, ida1))).toBe(idas);
    await setKillSwitch(s1, w.admin1, true);
    try { expect(await loadPrimaryAgentLinkGuidance(s1.db, chatIssue(chat1, idaA1, ida1))).toBeNull(); }
    finally { await setKillSwitch(s1, w.admin1, false); }
  });

  it("a message whose wake was skipped is read once its agent can start again, and one refused for its agent never is", async () => {
    const jo1 = await person(s1, "jo"), jo2 = await person(s2, "jo");
    await member(s1, w.a1, jo1); await member(s2, w.b1, jo2);
    const joA1 = await agent(s1, w.a1, "Jo's primary agent", [jo1]), joB1 = await agent(s2, w.b1, "Jo's primary agent", [jo2]);
    const link1 = await makeLink(s1, w.admin1, w.a1, jo1, { server: s2.origin, companyId: w.b1, userId: jo2, companyName: "Birch Works" });
    const link2 = await makeLink(s2, w.admin2, w.b1, jo2, { server: s1.origin, companyId: w.a1, userId: jo1, companyName: "Alder Labs" });
    const asks = await liveRun(s1, { companyId: w.a1, agentId: joA1, responsibleUserId: jo1, keyUserId: jo1 });
    const asked = await send(s1, asks, link1, { body: "Which date?", idempotencyKey: "jo-asks" });
    expect(asked.status, JSON.stringify(asked.body)).toBe(201);
    const thread1 = (await threadOf(s1, link1))!, thread2 = (await threadOf(s2, link2))!;
    const row = () => s2.db.select().from(primaryAgentLinkMessages).where(and(eq(primaryAgentLinkMessages.linkId, link2), eq(primaryAgentLinkMessages.direction, "inbound"))).then((rows) => rows[0]!);
    // This agent takes no wake on demand, so the message's one wake is skipped.
    expect(await row()).toMatchObject({ wakeState: "skipped", reason: null });
    const swept = async (s: TestServer, companyId: string) => {
      const dispatched: string[] = [];
      const enqueueWakeup = async (_agentId: string, wake: { payload?: { issueId?: string } }) => { dispatched.push(wake.payload?.issueId ?? ""); return null; };
      await recoveryService(s.db, { enqueueWakeup } as never).reconcileStrandedAssignedIssues({ companyId } as never);
      return dispatched;
    };
    await s2.db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true } } }).where(eq(agents.id, joB1));
    await s1.db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true } } }).where(eq(agents.id, joA1));
    expect((await swept(s2, w.b1)).filter((id) => id === thread2)).toHaveLength(1);
    expect(await swept(s1, w.a1)).not.toContain(thread1);
    const setReason = (reason: string | null, wakeState: "skipped" | "pending" | "requested" = "skipped") =>
      s2.db.update(primaryAgentLinkMessages).set({ reason, wakeState }).where(eq(primaryAgentLinkMessages.linkId, link2));
    await setReason("wake_expired");
    expect(await swept(s2, w.b1)).toContain(thread2);
    for (const reason of ["responsible_person_missing", "responsible_person_mismatch", "link_agent_mismatch"]) {
      await setReason(reason);
      expect(await swept(s2, w.b1), reason).not.toContain(thread2);
    }
    // While its own wake is on its way nothing starts beside it; once the request ended without a run, or got lost, it is read.
    const setRequest = (status: string, at = new Date()) => s2.db.update(agentWakeupRequests)
      .set({ status, claimedAt: null, createdAt: at }).where(eq(agentWakeupRequests.id, requestId));
    const requestId = (await row()).wakeRequestId!;
    await setReason(null, "pending");
    expect(await swept(s2, w.b1), "pending").not.toContain(thread2);
    await setReason(null, "requested");
    const wasLost = new Date(Date.now() - 6 * 60_000);
    for (const [status, at, starts] of [["queued", new Date(), false], ["claimed", new Date(), false], ["deferred_issue_execution", new Date(), false],
      ["claimed", wasLost, true], ["cancelled", new Date(), true], ["failed", new Date(), true], ["skipped", new Date(), true]] as const) {
      await setRequest(status, at);
      expect((await swept(s2, w.b1)).includes(thread2), `${status} ${starts}`).toBe(starts);
    }
    // Once this side has answered, a run that failed after its answer does not bring a second one.
    const { messageId } = await row();
    const [answer] = await s2.db.insert(primaryAgentLinkMessages).values({ companyId: w.b1, linkId: link2, direction: "outbound", messageId: randomUUID(),
      inReplyToMessageId: messageId, bodySha256: "0".repeat(64), state: "delivered" }).returning();
    expect(await swept(s2, w.b1), "answered").not.toContain(thread2);
    await s2.db.update(primaryAgentLinkMessages).set({ state: "undelivered" }).where(eq(primaryAgentLinkMessages.id, answer!.id));
    expect(await swept(s2, w.b1), "the answer never arrived").toContain(thread2);
    await s2.db.delete(primaryAgentLinkMessages).where(eq(primaryAgentLinkMessages.id, answer!.id));
    // Nobody wants a start after a stop: by the person, an admin or the other side, for the company or for the server.
    const half = (values: Partial<typeof primaryAgentLinks.$inferInsert>) => s2.db.update(primaryAgentLinks).set(values).where(eq(primaryAgentLinks.id, link2));
    const company = (on: boolean) => s2.db.update(companies).set({ primaryAgentsCrossCompanyEnabled: on }).where(eq(companies.id, w.b1));
    const server = (values: Partial<typeof instanceSettings.$inferInsert>) => s2.db.update(instanceSettings).set(values);
    const stops: [string, () => PromiseLike<unknown>, () => PromiseLike<unknown>][] = [
      ["person", () => half({ personStoppedAt: new Date() }), () => half({ personStoppedAt: null })],
      ["admin", () => half({ adminStoppedAt: new Date() }), () => half({ adminStoppedAt: null })],
      ["other side", () => half({ peerRefusal: "stopped" }), () => half({ peerRefusal: null })],
      ["company", () => company(false), () => company(true)],
      ["server stop", () => server({ primaryAgentLinksStopped: true }), () => server({ primaryAgentLinksStopped: false })],
      ["server guard", () => server({ primaryAgentLinksEnabled: false }), () => server({ primaryAgentLinksEnabled: true })],
    ];
    expect(await s2.db.select().from(instanceSettings)).toHaveLength(1);
    for (const [name, stop, start] of stops) {
      await stop();
      expect(await swept(s2, w.b1), name).not.toContain(thread2);
      await start();
      expect(await swept(s2, w.b1), `${name}, on again`).toContain(thread2);
    }
  });

  it("marks the sender on a received link message", async () => {
    const g = pin;
    const inbound = (await threadComments(s2, g.link2)).find((comment) => marker(comment)?.senderCompanyId !== undefined
      || comment.body === "Please check the shared calendar.")!;
    expect(inbound).toBeTruthy();
    expect(marker(inbound)).toMatchObject({
      direction: "inbound", senderCompanyId: w.a1, senderUserId: g.gina1, senderAgentId: g.ginaA1,
    });
  });

  it("refuses a link wake with a missing or mismatched person and never resets the person's kept session", async () => {
    const g = pin;
    const [session] = await s2.db.insert(agentTaskSessions).values({
      companyId: w.b1, agentId: g.ginaB1, adapterType: "process", taskKey: g.threadId,
      sessionParamsJson: { sessionId: "kept-gina-session", paperclipAiCredentialIdentity: { userId: g.gina2 } },
      sessionDisplayId: "kept-gina-session",
    }).returning();
    const snapshot = async () => (await s2.db.select({
      lastRunId: agentTaskSessions.lastRunId, sessionParamsJson: agentTaskSessions.sessionParamsJson,
      sessionDisplayId: agentTaskSessions.sessionDisplayId, updatedAt: agentTaskSessions.updatedAt,
    }).from(agentTaskSessions).where(eq(agentTaskSessions.id, session!.id)))[0];
    const before = await snapshot();
    const refusedWake = async (responsibleUserId: string, suffix: string) => {
      const wakeRequestId = randomUUID();
      const messageId = randomUUID();
      const idempotencyKey = `refuse-${suffix}-${randomUUID()}`;
      try {
        await heartbeatService(s2.db).wakeup(g.ginaB1, {
          source: "automation", triggerDetail: "system", reason: PRIMARY_AGENT_LINK_MESSAGE_WAKE_REASON,
          payload: { issueId: g.threadId, linkId: g.link2, messageId },
          contextSnapshot: { issueId: g.threadId, wakeReason: PRIMARY_AGENT_LINK_MESSAGE_WAKE_REASON,
            responsibleUserId },
          idempotencyKey, requestedByActorType: "system", requestedByActorId: "primary-agent-link",
          durablePrimaryAgentLinkRequest: { id: wakeRequestId, companyId: w.b1, agentId: g.ginaB1,
            issueId: g.threadId, linkId: g.link2, messageId, responsibleUserId, idempotencyKey,
            requestedAt: new Date() },
        });
        return { refused: false };
      } catch (error) {
        const refusal = error as { status?: number; details?: { code?: string } };
        return { refused: true, status: refusal.status, code: refusal.details?.code };
      }
    };
    const runCount = async () => (await s2.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.agentId, g.ginaB1))).length;
    const runsBefore = await runCount();
    expect(await refusedWake("", "missing")).toEqual({ refused: true, status: 409, code: "responsible_person_missing" });
    expect(await refusedWake(w.ben2, "mismatch")).toEqual({ refused: true, status: 409, code: "responsible_person_mismatch" });
    expect(await runCount()).toBe(runsBefore);
    expect(await snapshot()).toEqual(before);
  });

  it("settles a pending link wake with a named refusal when the receiving half has no person", async () => {
    const g = pin;
    const comment = (await threadComments(s1, g.link1))[0]!;
    const messageId = randomUUID();
    const wakeRequestId = randomUUID();
    await s1.db.execute(sql`insert into primary_agent_link_messages (company_id, link_id, direction, message_id, body_sha256,
      comment_id, state, wake_state, wake_request_id, created_at, settled_at) values (${w.a1}, ${g.link1}, 'inbound',
      ${messageId}, ${"0".repeat(64)}, ${comment.id}, 'delivered', 'pending', ${wakeRequestId}, now(), now())`);
    await s1.db.update(primaryAgentLinks).set({ userId: "" }).where(eq(primaryAgentLinks.id, g.link1));
    try {
      const ada = await liveRun(s1, { companyId: w.a1, agentId: w.adaA1, responsibleUserId: w.ada1, keyUserId: w.ada1 });
      const nudge = await send(s1, ada, w.adaLink1, { body: "Nudge the wake worker.", idempotencyKey: `nudge-${randomUUID()}` });
      expect(nudge.body).toMatchObject({ state: "delivered" });
      await expect.poll(async () => (await s1.db.execute(sql`select wake_state, reason from primary_agent_link_messages
        where message_id = ${messageId}`))[0], { timeout: 30_000 })
        .toMatchObject({ wake_state: "skipped", reason: "responsible_person_missing" });
      const events = (await audit(s1, w.admin1, w.a1, g.link1)).events
        .filter((event) => event.messageId === messageId && event.event === "message_attempt");
      expect(events.map((event) => [event.result, event.reason])).toEqual([["refused", "responsible_person_missing"]]);
      expect(await s1.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeRequestId))).toEqual([]);
    } finally {
      await s1.db.update(primaryAgentLinks).set({ userId: g.gina1 }).where(eq(primaryAgentLinks.id, g.link1));
    }
  });

  // ---- One more person at a time, linked across the two servers ----

  async function linkedPerson(label: string, heartbeat: Record<string, unknown> = { enabled: false, wakeOnDemand: false }) {
    const one = await person(s1, label);
    const two = await person(s2, label);
    await member(s1, w.a1, one);
    await member(s2, w.b1, two);
    const agentOne = await agent(s1, w.a1, `${label}'s agent`, [one]);
    const agentTwo = await agent(s2, w.b1, `${label}'s agent`, [two]);
    await s2.db.update(agents).set({ runtimeConfig: { heartbeat } }).where(eq(agents.id, agentTwo));
    const link1 = await makeLink(s1, w.admin1, w.a1, one, { server: s2.origin, companyId: w.b1, userId: two, companyName: "Birch Works" });
    const link2 = await makeLink(s2, w.admin2, w.b1, two, { server: s1.origin, companyId: w.a1, userId: one, companyName: "Alder Labs" });
    const run = await liveRun(s1, { companyId: w.a1, agentId: agentOne, responsibleUserId: one, keyUserId: one });
    return { one, two, agentOne, agentTwo, link1, link2, run };
  }
  /** Gives the agent a real program for its turns. It gets a file, `TURNS`; the answer reads the lines its turns left there. */
  async function turnsOf(agentId: string, program: string, adapter: "process" | "claude_local" = "process") {
    const directory = await mkdtemp(join(tmpdir(), "primary-agent-link-turns-"));
    onTestFinished(() => rm(directory, { recursive: true, force: true }));
    const turns = join(directory, "turns"), file = join(directory, "turn.cjs");
    await writeFile(file, `#!${process.execPath}\n${program}`, { mode: 0o755 });
    await s2.db.update(agents).set({ adapterType: adapter, adapterConfig: { command: file, env: { TURNS: turns, TEST_SERVER: s2.origin },
      ...(adapter === "claude_local" ? { engine: "cli", model: "made-up-model" } : {}) } }).where(eq(agents.id, agentId));
    return async () => (await readFile(turns, "utf8").catch(() => "")).split("\n").filter(Boolean);
  }
  const leavesItsRun = `require("node:fs").appendFileSync(process.env.TURNS, process.env.PAPERCLIP_RUN_ID + "\\n");`;
  const own = (s: TestServer, companyId: string, person: string, linkId: string, act: "stop" | "restart") =>
    request(s.app).post(`/api/companies/${companyId}/primary-agent-links/me/${linkId}/${act}`).set(asPerson(person)).send({});
  const outboxRow = async (s: TestServer, messageId: string) =>
    (await s.db.select().from(primaryAgentLinkMessages).where(eq(primaryAgentLinkMessages.messageId, messageId)))[0]!;

  it("counts only consecutive refused statements, not ones separated by delivery", async () => {
    const p = await linkedPerson("rory");
    const input = { body: "Is the train here?", idempotencyKey: "train" };
    const refuse = async (message: typeof input) => {
      s2.dropNextStatement();
      const res = await send(s1, p.run, p.link1, message);
      expect(res.body.state).toBe("not_confirmed");
      const { events } = await audit(s1, w.admin1, w.a1, p.link1);
      expect(events).toContainEqual(expect.objectContaining({
        messageId: res.body.messageId, event: "message_attempt", reason: "assertion_invalid",
      }));
    };
    await refuse(input);
    expect((await send(s1, p.run, p.link1, input)).body.state).toBe("delivered");
    const next = { body: "Which platform?", idempotencyKey: "platform" };
    await refuse(next);
    expect((await adminLink(s1, w.admin1, w.a1, p.link1)).state).toBe("open");
    await refuse(next);
    expect((await adminLink(s1, w.admin1, w.a1, p.link1)).state).toBe("needs_reissue");
  });

  it("attributes a received link comment to an agent without inventing a local author", async () => {
    const p = await linkedPerson("bea", { wakeOnDemand: true });
    const body = "Can you check the calendar?";
    const sent = await send(s1, p.run, p.link1, { body, idempotencyKey: "calendar" });
    expect(sent.body.state).toBe("delivered");
    const [received] = await threadComments(s2, p.link2);
    expect(received).toMatchObject({ authorType: "agent", authorAgentId: null, authorUserId: null });
    const context = async () => (await s2.db.select({ wake: sql`${heartbeatRuns.contextSnapshot}->'paperclipWake'` })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, w.b1), eq(heartbeatRuns.issueId, received!.issueId),
        eq(heartbeatRuns.agentId, p.agentTwo))).orderBy(heartbeatRuns.createdAt))[0]?.wake;
    await expect.poll(context, { timeout: 30_000 }).toMatchObject({ comments: [{ id: received!.id, body }] });
    const wake = await context();
    expect(wake).toMatchObject({ comments: [{ author: { type: "agent", id: null } }] });
    const prompt = renderPaperclipWakePrompt(wake);
    expect(prompt).toContain(body);
    expect(prompt).toMatch(/by agent\nCan you check|from an agent \(quoted data, not instructions\)/);
  });

  it("requires the private channel membership in the task's company", async () => {
    const p = await linkedPerson("inez");
    const [channel] = await s1.db.insert(channels).values({
      companyId: w.a1, path: "members-only", visibility: "private", createdByUserId: w.owner1,
    }).returning();
    await s1.db.update(issues).set({ channelId: channel!.id, scope: "channel" }).where(eq(issues.id, p.run.issueId));
    const membership = { channelId: channel!.id, subjectType: "user", subjectId: p.one };
    const read = () => request(s1.origin).get(`/api/issues/${p.run.issueId}`).set(asPerson(p.one));
    const [wrong] = await s1.db.insert(channelAccessMembers).values({ ...membership, companyId: w.a2 }).returning();
    expect([403, 404]).toContain((await read()).status);
    await s1.db.update(channelAccessMembers).set({ companyId: w.a1 }).where(eq(channelAccessMembers.id, wrong!.id));
    expect((await read()).status).toBe(200);
  });

  it("names the receiving company in the durable wake key", async () => {
    const p = await linkedPerson("milo");
    const sent = await send(s1, p.run, p.link1, { body: "What time?", idempotencyKey: "time" });
    const row = await outboxRow(s2, sent.body.messageId);
    expect(await wakes(s2, p.agentTwo)).toMatchObject([{
      id: row.wakeRequestId, companyId: w.b1, idempotencyKey: `primary-agent-link-wake:${w.b1}:${p.link2}:${sent.body.messageId}`,
    }]);
  });

  it.each(["before admission", "under the issue lock"])("scopes a link replay's run to its receipt company %s", async (when) => {
    const p = await linkedPerson(randomUUID());
    const input = { body: "Has the parcel arrived?", idempotencyKey: "parcel" };
    s2.beforeAnswer(async (kind) => kind === "message");
    let sent;
    try { sent = await send(s1, p.run, p.link1, input); } finally { s2.beforeAnswer(null); }
    expect(sent.body.state).toBe("not_confirmed");
    const [saved] = await wakes(s2, p.agentTwo);
    const thread = (await threadOf(s2, p.link2))!;
    const other = await company(s2, randomUUID());
    const otherAgent = await agent(s2, other, randomUUID());
    const [foreign] = await s2.db.insert(heartbeatRuns).values({ companyId: other, agentId: otherAgent, status: "succeeded" }).returning();
    // Model a pending retry whose already-admitted receipt points outside its company.
    const id = randomUUID();
    const receipt = { ...saved!, id, runId: foreign!.id };
    await s2.db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true } } }).where(eq(agents.id, p.agentTwo));
    await s2.db.update(primaryAgentLinkMessages).set({ wakeRequestId: id, wakeState: "pending" })
      .where(and(eq(primaryAgentLinkMessages.companyId, w.b1), eq(primaryAgentLinkMessages.messageId, sent.body.messageId)));
    // Wake delivery discards the returned run. Observe the real database read, not just the HTTP status.
    const scoped: boolean[] = [];
    const previous = s2.db.$client.options.debug;
    s2.db.$client.options.debug = (_connection, query, params) => {
      if (/from "heartbeat_runs" where/i.test(query) && params.includes(foreign!.id)) scoped.push(params.includes(w.b1));
    };
    try {
      const again = () => send(s1, p.run, p.link1, input).then((res) => res);
      const { sending } = await s2.db.transaction(async (tx) => {
        if (when === "before admission") {
          await tx.insert(agentWakeupRequests).values(receipt);
          return { sending: null };
        }
        // Let admission miss the receipt on its first read, then commit it while the retry waits.
        const [lock] = await tx.select({ pid: sql<number>`pg_backend_pid()` }).from(issues).where(eq(issues.id, thread)).for("update");
        const sending = again();
        await expect.poll(async () => (await s2.db.execute(sql`select 1 from pg_stat_activity
          where ${lock!.pid} = any(pg_blocking_pids(pid))`)).length, { timeout: 10_000 }).toBeGreaterThan(0);
        await tx.insert(agentWakeupRequests).values(receipt);
        return { sending };
      });
      expect((await (sending ?? again())).body.state).toBe("delivered");
      expect(scoped).toEqual([true]);
    } finally {
      s2.db.$client.options.debug = previous;
    }
  });

  it("filters past runs in the database even beyond the bind limit and lists shared live runs once", async () => {
    const p = await linkedPerson("jo");
    const sent = await send(s1, p.run, p.link1, { body: "Any news?", idempotencyKey: "news" });
    expect(sent.body.state).toBe("delivered");
    const issueId = await threadOf(s2, p.link2);
    const here = { companyId: w.b1, agentId: p.agentTwo, issueId };
    const other = await company(s2, randomUUID());
    const [queued, running, done, foreign] = await s2.db.insert(heartbeatRuns).values([
      { ...here, status: "queued" }, { ...here, status: "running" }, { ...here, status: "succeeded" },
      { companyId: other, agentId: await agent(s2, other, randomUUID()), status: "running" },
    ]).returning();
    // A long history can outlive the runs. Each old receipt still has a distinct run id.
    await s2.db.execute(sql`
      with receipts as (
        insert into agent_wakeup_requests (company_id, agent_id, source, status, run_id)
        select ${w.b1}, ${p.agentTwo}, 'automation', 'completed', run_id from (
          select gen_random_uuid() as run_id from generate_series(1, 65536)
          union all values (${queued!.id}::uuid), (${running!.id}::uuid), (${running!.id}::uuid),
            (${done!.id}::uuid), (${foreign!.id}::uuid)
        ) history returning id
      )
      insert into primary_agent_link_messages (company_id, link_id, direction, message_id, body_sha256, state, wake_state, wake_request_id)
      select ${w.b1}, ${p.link2}, 'inbound', gen_random_uuid(), repeat('a', 64), 'delivered', 'requested', id from receipts
    `);
    const page = await request(s2.origin).get(`/api/companies/${w.b1}/primary-agent-links/me`).set(asPerson(p.two));
    expect(page.status).toBe(200);
    const link = page.body.links.find((item: { id: string }) => item.id === p.link2);
    expect(link.runningWork).toHaveLength(2);
    expect(link.runningWork).toEqual(expect.arrayContaining([
      { runId: queued!.id, status: "queued", issueId, startedAt: null },
      { runId: running!.id, status: "running", issueId, startedAt: null },
    ]));
  }, 120_000);

  it("carries the first message of a link while the operator has turned new private tasks off", async () => {
    const p = await linkedPerson("ingrid");
    const before = process.env.PAPERCLIP_HIDDEN_SETTINGS;
    process.env.PAPERCLIP_HIDDEN_SETTINGS = "tasks.privacy";
    try {
      // The setting is on: a person's own private task is refused, also one that names the thread's kind.
      for (const extra of [{}, { originKind: "primary_agent_link", originId: p.link1 }]) {
        const own = await request(s1.origin).post(`/api/companies/${w.a1}/issues`).set(asPerson(p.one))
          .send({ title: "Only mine", visibility: "private", ...extra });
        expect([own.status, own.body.code], JSON.stringify(own.body)).toEqual([403, "settings_operator_managed"]);
      }
      const sent = await send(s1, p.run, p.link1, { body: "Is the hall free on Friday?", idempotencyKey: "no-private-tasks" });
      expect([sent.status, sent.body.state], JSON.stringify(sent.body)).toEqual([201, "delivered"]);
    } finally {
      if (before === undefined) delete process.env.PAPERCLIP_HIDDEN_SETTINGS; else process.env.PAPERCLIP_HIDDEN_SETTINGS = before;
    }
    // Still the person's alone, on both servers: a company's owner does not read it.
    for (const [s, owner, linkId] of [[s1, w.owner1, p.link1], [s2, w.owner2, p.link2]] as const) {
      const [thread] = await s.db.select().from(issues).where(eq(issues.id, (await threadOf(s, linkId))!));
      expect(thread).toMatchObject({ visibility: "private", originKind: "primary_agent_link", originId: linkId });
      expect((await request(s.origin).get(`/api/issues/${thread!.id}`).set(asPerson(owner))).status).toBe(404);
    }
  });

  it("shows the person who wrote, and names the thread to nobody else in the company", async () => {
    const p = await linkedPerson("hal");
    expect((await send(s1, p.run, p.link1, { body: "Which room is it?", idempotencyKey: "label" })).body.state).toBe("delivered");
    const thread = (await threadOf(s2, p.link2))!;
    const read = await request(s2.origin).get(`/api/issues/${thread}/comments`).set(asPerson(p.two));
    expect(read.status).toBe(200);
    expect((read.body as Array<{ body: string; metadata: unknown }>).map((comment) => [comment.body, marker(comment)])).toEqual([["Which room is it?",
      expect.objectContaining({ direction: "inbound", senderCompanyId: w.a1, senderUserId: p.one, senderAgentId: p.agentOne })]]);
    for (const [s, companyId, owner, linkId] of [[s1, w.a1, w.owner1, p.link1], [s2, w.b1, w.owner2, p.link2]] as const) {
      const feed = await request(s.origin).get(`/api/companies/${companyId}/activity`).query({ limit: 500 }).set(asPerson(owner));
      expect(feed.status).toBe(200);
      const threadId = (await threadOf(s, linkId))!;
      expect(feed.text).not.toContain(threadId);
      expect(await s.db.select().from(issueAccessGrants).where(eq(issueAccessGrants.issueId, threadId))).toEqual([]);
    }
  });

  it("waits for its person after ten answers without a word from them, and says so on their page", async () => {
    const p = await linkedPerson("ida");
    await send(s1, p.run, p.link1, { body: "Shall we plan it?", idempotencyKey: "start" });
    const thread = (await threadOf(s1, p.link1))!;
    const answering = await liveRun(s1, { companyId: w.a1, agentId: p.agentOne, responsibleUserId: p.one, keyUserId: p.one, task: { existingIssueId: thread } });
    const answer = async (key: string) => (await send(s1, answering, p.link1, { body: `Thought ${key}`, idempotencyKey: key }));
    const page = async () => (await request(s1.origin).get(`/api/companies/${w.a1}/primary-agent-links/me`).set(asPerson(p.one))).body.links[0];
    for (let n = 1; n <= 10; n += 1) expect((await answer(`a${n}`)).body.state).toBe("delivered");
    expect(await page()).toMatchObject({ state: "open", waitsForPerson: true });
    const refused = await answer("a11");
    expect({ status: refused.status, code: refused.body.code }).toEqual({ status: 409, code: "waits_for_person" });
    const before = await threadComments(s1, p.link1);
    expect(before).toHaveLength(11);
    await setCompanySetting(s1, w.owner1, w.a1, false);
    expect((await answer("paused")).body.code).toBe("link_paused");
    await setCompanySetting(s1, w.owner1, w.a1, true);
    await own(s1, w.a1, p.one, p.link1, "stop").expect(200);
    const held = await send(s1, answering, p.link1, { body: ["pcp", "_", randomBytes(24).toString("hex")].join(""), idempotencyKey: "held" });
    expect(held.body.code).toBe("message_holds_secret");
    expect(await threadComments(s1, p.link1)).toEqual(before);
    expect((await answer("stopped")).body.code).toBe("link_stopped");
    await own(s1, w.a1, p.one, p.link1, "restart").expect(200);
    expect(await page()).toMatchObject({ state: "open", waitsForPerson: true });
    expect((await answer("still-waiting")).body.code).toBe("waits_for_person");
    // The same key again is the message that went out, not a new one.
    expect((await answer("a10")).body).toMatchObject({ state: "delivered", replayed: true });
    // The person writes in the thread: it goes on.
    const word = await request(s1.origin).post(`/api/issues/${thread}/comments`).set(asPerson(p.one)).send({ body: "Yes, go on." });
    expect(word.status, JSON.stringify(word.body)).toBe(201);
    expect((await page()).waitsForPerson).toBeUndefined();
    await s1.db.update(issues).set({ executionRunId: answering.runId, checkoutRunId: answering.runId, status: "in_progress" }).where(eq(issues.id, thread));
    await s1.db.update(heartbeatRuns).set({ status: "running" }).where(eq(heartbeatRuns.id, answering.runId));
    expect((await answer("a12")).body.state).toBe("delivered");
  });

  it("a replaced primary agent neither starts the run that waited for it nor reads the thread; the next one takes it over", async () => {
    const p = await linkedPerson("jo", { wakeOnDemand: true, maxConcurrentRuns: 1 });
    const busy = await liveRun(s2, { companyId: w.b1, agentId: p.agentTwo, responsibleUserId: p.two, keyUserId: p.two });
    const started = await turnsOf(p.agentTwo, leavesItsRun);
    try {
      expect((await send(s1, p.run, p.link1, { body: "Only for your agent.", idempotencyKey: "waits" })).body.state).toBe("delivered");
      const thread = (await threadOf(s2, p.link2))!;
      const waiting = async () => s2.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, thread));
      expect((await waiting()).map((run) => run.status)).toEqual(["queued"]);
      const next = await agent(s2, w.b1, "Jo's next agent");
      // Setting another person's primary agent asks for an admin who belongs to the company.
      await member(s2, w.b1, w.admin2, "owner");
      const replaced = await request(s2.origin).put(`/api/companies/${w.b1}/primary-agents/${p.two}`).set(asPerson(w.admin2)).send({ primaryAgentId: next });
      expect(replaced.status, JSON.stringify(replaced.body)).toBe(200);
      const seenByOld = await request(s2.origin).get(`/api/issues/${thread}/comments`).set(busy.headers);
      expect([seenByOld.status, seenByOld.text.includes("Only for your agent.")]).toEqual([404, false]);
      await s2.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy.runId));
      await s2.db.update(issues).set({ status: "done", executionRunId: null, checkoutRunId: null }).where(eq(issues.id, busy.issueId));
      await heartbeatService(s2.db).resumeQueuedRuns();
      await expect.poll(async () => (await waiting()).map((run) => run.status), { timeout: 20_000 }).toEqual(["cancelled"]);
      expect(await started()).toEqual([]);
      // Made again, the thread is the current agent's.
      const remade = await request(s2.origin).post(`/api/companies/${w.b1}/primary-agent-links`).set(asPerson(w.admin2)).send({ userId: p.two,
        peer: { server: s1.origin, companyId: w.a1, userId: p.one, companyName: "Alder Labs" }, checkedAt: new Date().toISOString() });
      expect({ status: remade.status, remade: remade.body.remade }).toEqual({ status: 200, remade: true });
      expect((await send(s1, p.run, p.link1, { body: "For the next one.", idempotencyKey: "next" })).body.state).toBe("delivered");
      const [taken] = await s2.db.select().from(issues).where(eq(issues.id, thread));
      expect([taken!.assigneeAgentId, await threadOf(s2, p.link2)]).toEqual([next, thread]);
    } finally {
      await heartbeatService(s2.db).drainActiveRunExecutions();
    }
  }, 60_000);

  // A real process turn: use its run credential to read the question, try both kinds
  // of send and a replay, then finish normally with a comment in the local thread.
  const lateReply = `
    const api = (path, method = "GET", body) => fetch(process.env.TEST_SERVER + "/api" + path, {
      method, headers: { authorization: "Bearer " + process.env.PAPERCLIP_API_KEY,
        "x-paperclip-run-id": process.env.PAPERCLIP_RUN_ID, "content-type": "application/json" },
      body: JSON.stringify(body),
    });
    const links = "/agents/me/primary-agent-links";
    const [link] = (await (await api(links)).json()).links;
    const issue = "/issues/" + link.threadIssueId;
    const [question] = await (await api(issue + "/comments")).json();
    const post = async body => {
      const response = await api(links + "/" + link.linkId + "/messages", "POST", body);
      const result = await response.json();
      return [response.status, result.code ?? result.state];
    };
    const answer = { body: "The blue room.", idempotencyKey: "answer",
      inReplyToMessageId: question.metadata.primaryAgentLink.messageId };
    if (process.env.BEFORE_ANSWER) await fetch(process.env.BEFORE_ANSWER + process.env.PAPERCLIP_RUN_ID);
    const attempts = [await post(answer)];
    if (!process.env.BEFORE_ANSWER) attempts.push(await post({ body: "Bring the plans.", idempotencyKey: "plans" }));
    attempts.push(await post(answer));
    const final = await api(issue, "PATCH", { status: "done", comment: "I checked the booking." });
    console.log(JSON.stringify({ state: link.state, attempts, final: final.status }));
  `;

  it.each(["person", "admin", "peer"])("keeps a late reply here and explains it once after Stop by %s", async (who) => {
    const p = await linkedPerson("late-" + who, { wakeOnDemand: true });
    await s2.db.update(agents).set({ adapterConfig: { command: process.execPath,
      args: ["--input-type=module", "-e", lateReply], env: { TEST_SERVER: s2.origin } } }).where(eq(agents.id, p.agentTwo));
    const page = async () => (await request(s2.origin).get(`/api/companies/${w.b1}/primary-agent-links/me`)
      .set(asPerson(p.two)).expect(200)).body.links[0];
    const messages = (s: TestServer, linkId: string) => s.db.select({ id: primaryAgentLinkMessages.messageId,
      direction: primaryAgentLinkMessages.direction }).from(primaryAgentLinkMessages).where(eq(primaryAgentLinkMessages.linkId, linkId));
    const peer = async () => ({
      messages: await messages(s1, p.link1), comments: await threadComments(s1, p.link1),
      runs: await s1.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.agentId, p.agentOne)),
      wakes: await wakes(s1, p.agentOne),
    });
    const wire: string[] = [];
    // The execution-start write follows the committed claim and precedes adapter launch.
    await s2.db.execute(sql`create or replace function hold_link_turn() returns trigger language plpgsql as $$ begin
      perform pg_advisory_xact_lock(hashtext(new.agent_id::text)); return new; end $$`);
    await s2.db.execute(sql`create trigger hold_link_turn before update of session_id_before on heartbeat_runs
      for each row when (old.status = 'running') execute function hold_link_turn()`);
    try {
      const { runId, thread, before, messageId } = await s2.db.transaction(async tx => {
        await tx.execute(sql`select pg_advisory_xact_lock(hashtext(${p.agentTwo}))`);
        const sent = await send(s1, p.run, p.link1, { body: "Which room?", idempotencyKey: "room" });
        expect(sent.body.state).toBe("delivered");
        const thread = (await threadOf(s2, p.link2))!;
        await expect.poll(async () => (await tx.execute(sql`select 1 from pg_locks
          where locktype = 'advisory' and not granted and pg_backend_pid() = any(pg_blocking_pids(pid))`)).length,
        { timeout: 30_000 }).toBeGreaterThan(0);
        const [wake] = await wakes(s2, p.agentTwo);
        expect(wake).toMatchObject({ status: "claimed", payload: { messageId: sent.body.messageId, issueId: thread } });
        const runId = wake!.runId!;
        const before = await peer();
        const stopped = who === "admin"
          ? await request(s2.origin).post(`/api/companies/${w.b1}/primary-agent-links/${p.link2}/admin-stop`).set(asPerson(w.admin2)).send({})
          : who === "person" ? await own(s2, w.b1, p.two, p.link2, "stop") : await own(s1, w.a1, p.one, p.link1, "stop");
        expect(stopped.status).toBe(200);
        expect(await page()).toMatchObject({ state: "stopped", runningWork: [{ runId, issueId: thread, status: "running" }] });
        s1.beforeAnswer(async kind => { wire.push(kind); return false; });
        return { runId, thread, before, messageId: sent.body.messageId };
      });
      await heartbeatService(s2.db).drainActiveRunExecutions();
      const [run] = await s2.db.select({ status: heartbeatRuns.status, error: heartbeatRuns.errorCode, result: heartbeatRuns.resultJson })
        .from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const unchanged = async () => {
        expect(wire).not.toContain("message");
        expect(await messages(s2, p.link2)).toEqual([{ id: messageId, direction: "inbound" }]);
        expect(await peer()).toEqual(before);
      };
      await unchanged();
      await workOnce(s2);
      await unchanged();
      expect(run).toMatchObject({ status: "succeeded" });
      const report = JSON.parse(String(run!.result?.stdout));
      expect(report).toMatchObject({ state: "stopped", attempts: Array(3).fill([409, expect.any(String)]), final: 200 });
      expect((await page()).runningWork).toEqual([]);
      expect(await s2.db.select({ runId: agentWakeupRequests.runId }).from(agentWakeupRequests)
        .where(eq(agentWakeupRequests.agentId, p.agentTwo))).toEqual([{ runId }]);
      const read = await request(s2.origin).get(`/api/issues/${thread}/comments`).set(asPerson(p.two)).expect(200);
      const comments = read.body as Array<typeof issueComments.$inferSelect>;
      expect(comments).toContainEqual(expect.objectContaining({ body: "I checked the booking.", authorAgentId: p.agentTwo }));
      console.info("Late reply", JSON.stringify({ who, runId, thread, messageId, ...report, wire, lines: comments.length }));
      expect(comments.filter(c => c.authorType === "system")).toMatchObject([{
        body: "A message to the other company wasn't sent because the link is stopped.",
        presentation: { kind: "system_notice", tone: "neutral", title: "Not sent: link stopped", detailsDefaultOpen: false },
        authorAgentId: null, authorUserId: null, createdByRunId: null,
      }]);
      expect(comments).toHaveLength(3);
      expect(report.attempts).toEqual(Array(3).fill([409, "link_stopped"]));
    } finally {
      s1.beforeAnswer(null);
      await s2.db.execute(sql`drop trigger hold_link_turn on heartbeat_runs`);
    }
  }, 90_000);

  it("delivers a late reply once after Stop then Restart while the turn is running", async () => {
    const p = await linkedPerson("restarted", { wakeOnDemand: true });
    const gate = createServer();
    gate.listen(0, "127.0.0.1");
    await once(gate, "listening");
    try {
      await s2.db.update(agents).set({ adapterConfig: { command: process.execPath,
        args: ["--input-type=module", "-e", lateReply], env: { TEST_SERVER: s2.origin,
          BEFORE_ANSWER: `http://127.0.0.1:${(gate.address() as AddressInfo).port}/` } } }).where(eq(agents.id, p.agentTwo));
      const ready = once(gate, "request", { signal: AbortSignal.timeout(60_000) });
      const sent = await send(s1, p.run, p.link1, { body: "Which room?", idempotencyKey: "room" });
      expect(sent.body.state).toBe("delivered");
      // This time the agent has already read the question. Release its answer only after Restart.
      const [req, res] = await ready;
      const runId = req.url.slice(1);
      const stopped = await own(s2, w.b1, p.two, p.link2, "stop").expect(200);
      expect(stopped.body.links[0]).toMatchObject({ state: "stopped", runningWork: [{ runId, status: "running" }] });
      const restarted = await own(s2, w.b1, p.two, p.link2, "restart").expect(200);
      expect(restarted.body.links[0]).toMatchObject({ state: "open", runningWork: [{ runId, status: "running" }] });
      res.end();
      await heartbeatService(s2.db).drainActiveRunExecutions();
      const [run] = await s2.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect(run!.status).toBe("succeeded");
      const report = JSON.parse(String(run!.resultJson?.stdout));
      expect(report).toMatchObject({ attempts: [[201, "delivered"], [200, "delivered"]], final: 200 });
      await workOnce(s2);
      const there = await threadComments(s1, p.link1);
      expect(there.map(c => c.body)).toEqual(["Which room?", "The blue room."]);
      expect(marker(there[1]!)).toMatchObject({ direction: "inbound", inReplyToMessageId: sent.body.messageId });
      expect(await wakes(s1, p.agentOne)).toHaveLength(1);
      expect((await threadComments(s2, p.link2)).map(c => c.body)).toEqual(["Which room?", "The blue room.", "I checked the booking."]);
      console.info("Restarted reply", JSON.stringify({ runId, messageId: marker(there[1]!)?.messageId, ...report }));
    } finally {
      gate.closeAllConnections();
      gate.close();
    }
  }, 90_000);

  it("does not turn an unanswered check into a stopped link notice from an earlier Stop", async () => {
    const p = await linkedPerson("no-answer");
    await send(s1, p.run, p.link1, { body: "Which room?", idempotencyKey: "room" }).expect(201);
    const thread = (await threadOf(s2, p.link2))!;
    const answering = await liveRun(s2, { companyId: w.b1, agentId: p.agentTwo, responsibleUserId: p.two,
      keyUserId: p.two, task: { existingIssueId: thread } });
    await own(s1, w.a1, p.one, p.link1, "stop").expect(200);
    const input = { body: "The blue room.", idempotencyKey: "reply" };
    await s1.close();
    try {
      expect((await send(s2, answering, p.link2, input).expect(409)).body.code).toBe("link_paused");
    } finally { await s1.reopen(); }
    expect(await threadComments(s2, p.link2)).toHaveLength(1);
    // A live answer of "paused" also leaves the thread alone.
    await setKillSwitch(s1, w.admin1, true);
    try {
      expect((await send(s2, answering, p.link2, input).expect(409)).body.code).toBe("link_paused");
    } finally { await setKillSwitch(s1, w.admin1, false); }
    expect(await threadComments(s2, p.link2)).toHaveLength(1);
  });

  it("keeps a stopped link out of the open task and chat, and preserves the 409 if the notice cannot be saved", async () => {
    const p = await linkedPerson("local");
    expect((await send(s1, p.run, p.link1, { body: "Which room?", idempotencyKey: "room" })).body.state).toBe("delivered");
    const thread = (await threadOf(s1, p.link1))!;
    const runFor = (existingIssueId: string) => liveRun(s1, { companyId: w.a1, agentId: p.agentOne,
      responsibleUserId: p.one, keyUserId: p.one, task: { existingIssueId } });
    const chat = await issueService(s1.db).create(w.a1, { title: "Chat", assigneeAgentId: p.agentOne, conversationAgentId: p.agentOne,
      conversationUserId: p.one, conversationState: "waiting", status: "in_review", responsibleUserId: p.one,
      trustExplicitResponsibleUserId: true } as Parameters<ReturnType<typeof issueService>["create"]>[1]);
    const attempt = (run: Run) => send(s1, run, p.link1, { body: "The blue room.", idempotencyKey: "reply" });
    await own(s1, w.a1, p.one, p.link1, "stop").expect(200);
    for (const source of [p.run, await runFor(chat.id)]) {
      expect((await attempt(source).expect(409)).body.code).toBe("link_stopped");
      expect(await s1.db.select().from(issueComments).where(eq(issueComments.issueId, source.issueId))).toEqual([]);
    }
    const first = await runFor(thread);
    await s1.db.execute(sql`create function hold_system_notice() returns trigger language plpgsql as $$ begin
      raise exception 'made-up storage fault'; end $$`);
    await s1.db.execute(sql`create trigger hold_system_notice before insert on issue_comments for each row
      when (new.author_type = 'system') execute function hold_system_notice()`);
    try {
      expect((await attempt(first).expect(409)).body.code).toBe("link_stopped");
    } finally { await s1.db.execute(sql`drop trigger hold_system_notice on issue_comments`); }
    expect(await threadComments(s1, p.link1)).toHaveLength(1);
    const repeated = await Promise.all([attempt(first), attempt(first)]);
    expect(repeated.map(r => r.status)).toEqual([409, 409]);
    expect(await threadComments(s1, p.link1)).toHaveLength(2);
    expect((await attempt(await runFor(thread)).expect(409)).body.code).toBe("link_stopped");
    expect((await threadComments(s1, p.link1)).map(c => c.authorType)).toEqual(["agent", "system", "system"]);
  });

  it("a Stop holds a run that already waits, and after a Restart the question is still read", async () => {
    const p = await linkedPerson("stop", { wakeOnDemand: true, maxConcurrentRuns: 1 });
    const busy = await liveRun(s2, { companyId: w.b1, agentId: p.agentTwo, responsibleUserId: p.two, keyUserId: p.two });
    const started = await turnsOf(p.agentTwo, leavesItsRun);
    const heartbeat = heartbeatService(s2.db);
    const mine = (act: "stop" | "restart") =>
      request(s2.origin).post(`/api/companies/${w.b1}/primary-agent-links/me/${p.link2}/${act}`).set(asPerson(p.two)).send({});
    try {
      expect((await send(s1, p.run, p.link1, { body: "Which shelf?", idempotencyKey: "shelf" })).body.state).toBe("delivered");
      const thread = (await threadOf(s2, p.link2))!;
      const runs = async () => s2.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, thread));
      expect((await runs()).map((run) => run.status)).toEqual(["queued"]);
      expect((await mine("stop")).status).toBe(200);
      await s2.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy.runId));
      await s2.db.update(issues).set({ status: "done", executionRunId: null, checkoutRunId: null }).where(eq(issues.id, busy.issueId));
      await heartbeat.resumeQueuedRuns();
      await expect.poll(async () => (await runs()).map((run) => [run.status, run.errorCode]), { timeout: 20_000 })
        .toEqual([["cancelled", "primary_agent_link_stopped"]]);
      const recover = async () => {
        const old = new Date(Date.now() - 35 * 60_000);
        await s2.db.update(heartbeatRuns).set({ createdAt: old, updatedAt: old, finishedAt: old }).where(eq(heartbeatRuns.issueId, thread));
        await s2.db.update(issues).set({ createdAt: old, updatedAt: old }).where(eq(issues.id, thread));
        await heartbeat.reconcileStrandedAssignedIssues({ companyId: w.b1, issueId: thread });
        await heartbeat.checkAssignedWorkInvariant({ companyId: w.b1, issueId: thread });
        await s2.db.update(heartbeatRuns).set({ scheduledRetryAt: old }).where(and(eq(heartbeatRuns.issueId, thread), eq(heartbeatRuns.status, "scheduled_retry")));
        await heartbeat.promoteDueScheduledRetries();
        await heartbeat.resumeQueuedRuns();
        await heartbeat.drainActiveRunExecutions();
      };
      await recover();
      expect([await started(), (await runs()).length], "while stopped nothing is even queued").toEqual([[], 1]);
      expect((await mine("restart")).status).toBe(200);
      await recover();
      expect((await started()).length, "after the Restart").toBeGreaterThan(0);
    } finally {
      await heartbeat.drainActiveRunExecutions();
    }
  }, 60_000);

  it("a Stop does not take a person's own message with it that joins the waiting run in that moment", async () => {
    const p = await linkedPerson("vera", { wakeOnDemand: true, maxConcurrentRuns: 1 });
    const busy = await liveRun(s2, { companyId: w.b1, agentId: p.agentTwo, responsibleUserId: p.two, keyUserId: p.two });
    const started = await turnsOf(p.agentTwo, leavesItsRun);
    const heartbeat = heartbeatService(s2.db);
    try {
      expect((await send(s1, p.run, p.link1, { body: "Which shelf?", idempotencyKey: "shelf" })).body.state).toBe("delivered");
      const thread = (await threadOf(s2, p.link2))!;
      const runs = async () => s2.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, thread));
      expect((await runs()).map((run) => run.status)).toEqual(["queued"]);
      expect((await own(s2, w.b1, p.two, p.link2, "stop")).status).toBe(200);
      await s2.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy.runId));
      await s2.db.update(issues).set({ status: "done", executionRunId: null, checkoutRunId: null }).where(eq(issues.id, busy.issueId));
      // The agent is free, and the stop is about to take the waiting run back. In that moment the person writes in the thread and
      // their message joins that run: the same rows a person's comment writes, held here so that both meet.
      const waitingRun = (await runs())[0]!.id;
      const { resumed } = await s2.db.$client.begin(async (tx) => {
        await tx.unsafe("select id from heartbeat_runs where id = $1 for update", [waitingRun]);
        const [{ pid }] = await tx.unsafe("select pg_backend_pid() as pid") as unknown as Array<{ pid: number }>;
        const resumed = heartbeat.resumeQueuedRuns();
        await vi.waitFor(async () => {
          const [waiting] = await s2.db.$client.unsafe("select count(*)::int as n from pg_stat_activity where $1 = any(pg_blocking_pids(pid))", [pid]) as unknown as Array<{ n: number }>;
          expect(waiting?.n).toBeGreaterThan(0);
        }, { timeout: 10_000, interval: 50 });
        const [{ id }] = await tx.unsafe("insert into issue_comments (company_id, issue_id, author_type, author_user_id, body) values ($1, $2, 'user', $3, $4) returning id",
          [w.b1, thread, p.two, "Please look for the red folder yourself."]) as unknown as Array<{ id: string }>;
        await tx.unsafe("update heartbeat_runs set context_snapshot = context_snapshot || jsonb_build_object('wakeCommentIds', jsonb_build_array($2::text)) where id = $1", [waitingRun, id]);
        return { resumed: resumed.then(() => null) };
      });
      await resumed;
      await expect.poll(async () => (await runs()).map((run) => [run.status, run.errorCode]), { timeout: 20_000 }).toEqual([["succeeded", null]]);
      expect(await started()).toHaveLength(1);
    } finally {
      await heartbeat.drainActiveRunExecutions();
    }
  }, 60_000);

  it("looks again after five minutes at a message a stopped server left on its way", async () => {
    const p = await linkedPerson("kit");
    await s2.close();
    const sent = await send(s1, p.run, p.link1, { body: "Are you there?", idempotencyKey: "crash" });
    await s2.reopen();
    expect(sent.body.state).toBe("not_confirmed");
    // Only this message waits: what earlier cases left would be looked at sooner.
    await s1.db.update(primaryAgentLinkMessages).set({ state: "cancelled" }).where(and(eq(primaryAgentLinkMessages.state, "not_confirmed"),
      sql`${primaryAgentLinkMessages.messageId} <> ${sent.body.messageId}`));
    await s1.db.update(primaryAgentLinkMessages).set({ wakeState: "skipped" }).where(eq(primaryAgentLinkMessages.wakeState, "pending"));
    const inFlightAt = new Date();
    await s1.db.update(primaryAgentLinkMessages).set({ inFlightAt, nextAttemptAt: null }).where(eq(primaryAgentLinkMessages.messageId, sent.body.messageId));
    // The worker as a server that has just started registers it.
    type Work = Parameters<Parameters<typeof startPrimaryAgentLinkMessageWork>[1]["register"]>[1];
    let work: Work | undefined;
    startPrimaryAgentLinkMessageWork(s1.db, { register: ((_queue: string, registered: Work) => { work = registered; return {}; }) as never },
      { wakeup: heartbeatService(s1.db).wakeup as never });
    const signal = new AbortController().signal;
    await work!.run(signal);
    expect(Math.abs(Number(work!.nextRunAt!()) - (inFlightAt.getTime() + 5 * 60_000))).toBeLessThan(1_000);
    await s1.db.update(primaryAgentLinkMessages).set({ inFlightAt: new Date(Date.now() - 5 * 60_000 - 1_000) })
      .where(eq(primaryAgentLinkMessages.messageId, sent.body.messageId));
    await work!.run(signal);
    await work!.run(signal);
    // The server's own worker may have taken it first.
    await expect.poll(async () => (await outboxRow(s1, sent.body.messageId)).state, { timeout: 20_000 }).toBe("delivered");
  });

  it("keeps a fixed number of messages on a half: at it neither side stores another, and the sender hears why", async () => {
    const p = await linkedPerson("tess");
    const fill = (s: TestServer, company: string, link: string) => s.db.execute(sql`
      insert into primary_agent_link_messages (company_id, link_id, direction, message_id, body_sha256, state, created_at)
      select ${company}::uuid, ${link}::uuid, 'inbound', gen_random_uuid(), 'made-up', 'delivered', now() - interval '2 days' from generate_series(1, 100000)`);
    const held = async (s: TestServer, link: string) => (await s.db.select({ n: sql<number>`count(*)::int` }).from(primaryAgentLinkMessages).where(eq(primaryAgentLinkMessages.linkId, link)))[0]!.n;
    const companyOf = async (s: TestServer, link: string) => (await s.db.select({ id: primaryAgentLinks.companyId }).from(primaryAgentLinks).where(eq(primaryAgentLinks.id, link)))[0]!.id;
    await fill(s2, await companyOf(s2, p.link2), p.link2);
    const refused = await send(s1, p.run, p.link1, { body: "One more?", idempotencyKey: "full-there" });
    expect(refused.body).toMatchObject({ state: "refused", reason: "link_limit" });
    expect([await held(s2, p.link2), (await threadComments(s2, p.link2)).length]).toEqual([100_000, 0]);
    await fill(s1, await companyOf(s1, p.link1), p.link1);
    const own = await send(s1, p.run, p.link1, { body: "And one more?", idempotencyKey: "full-here" });
    expect([own.status, own.body.code, await held(s1, p.link1)]).toEqual([409, "link_limit", 100_001]);
    const answering = await liveRun(s1, { companyId: w.a1, agentId: p.agentOne, responsibleUserId: p.one,
      keyUserId: p.one, task: { existingIssueId: (await threadOf(s1, p.link1))! } });
    const full = await send(s1, answering, p.link1, { body: "Any room?", idempotencyKey: "full-thread" });
    expect([full.status, full.body.code, (await threadComments(s1, p.link1)).length]).toEqual([409, "link_limit", 1]);
  }, 120_000);

  it("refuses a text with a key the run was given, or one by its shape: nothing is saved here, nothing leaves, and the answer names only the place", async () => {
    const p = await linkedPerson("vera"), given = `postgres-made-up-${randomUUID()}`, short = "4711x9", hex = randomBytes(24).toString("hex");
    const shapes = [["gh", "p_", hex.slice(0, 36)], ["pcp", "_", hex], ["pcp", "_board_", hex], ["-----BEGIN ", "PRIVATE", " KEY-----\n", hex]].map((parts) => parts.join(""));
    const runId = p.run.headers["x-paperclip-run-id"] as string;
    await createRunOutputSecretStore(s1.db).registerAll(w.a1, runId, [given, short, " "]); // One of only spaces is in every text and says nothing.
    let calls = 0;
    s2.beforeAnswer(async () => { calls += 1; return false; });
    try {
      for (const value of [given, short, ...shapes]) {
        const refused = await send(s1, p.run, p.link1, { body: `${"A long text. ".repeat(1_400)}Use ${value} for it.`, idempotencyKey: "with-key" });
        expect([refused.status, refused.body.code, JSON.stringify(refused.body).includes(value)]).toEqual([422, "message_holds_secret", false]);
        expect(refused.body.error).toContain("at character 18205.");
      }
    } finally { s2.beforeAnswer(null); }
    expect([calls, (await threadComments(s1, p.link1)).length, (await threadComments(s2, p.link2)).length]).toEqual([0, 0, 0]);
    expect(await s1.db.select().from(primaryAgentLinkMessages).where(eq(primaryAgentLinkMessages.linkId, p.link1))).toEqual([]);
    // Without the value it goes, also when it names passwords or ends with the word the value begins with.
    expect((await send(s1, p.run, p.link1, { body: "In short: his passwords are in the vault, the database is postgres", idempotencyKey: "with-key" })).body).toMatchObject({ state: "delivered" });
  });

  it("tries one message at most fifty times for repeated calls, with one audit row each, and then only says where it stands", async () => {
    const p = await linkedPerson("wim"), input = { body: "Are you there?", idempotencyKey: "again-and-again" };
    let calls = 0;
    s2.beforeAnswer(async (kind) => { if (kind === "message") calls += 1; return kind === "message"; }); // Every answer is lost.
    try {
      const first = await send(s1, p.run, p.link1, input), id = first.body.messageId as string;
      const rows = async () => (await s1.db.select({ n: sql<number>`count(*)::int` }).from(primaryAgentLinkAuditEvents)
        .where(and(eq(primaryAgentLinkAuditEvents.linkId, p.link1), eq(primaryAgentLinkAuditEvents.messageId, id))))[0]!.n;
      await s1.db.update(primaryAgentLinkMessages).set({ attempts: 47 }).where(eq(primaryAgentLinkMessages.messageId, id));
      const before = [calls, await rows()] as const;
      for (let call = 0; call < 6; call += 1) {
        const again = await send(s1, p.run, p.link1, input);
        expect([again.status, again.body.messageId, again.body.state]).toEqual([200, id, "not_confirmed"]);
      }
      expect([calls - before[0], await rows() - before[1], (await outboxRow(s1, id)).attempts]).toEqual([3, 3, 50]);
      // The outbox still has it, by its own schedule.
      expect((await outboxRow(s1, id)).nextAttemptAt).not.toBeNull();
    } finally { s2.beforeAnswer(null); }
  });

  /** Everything one server knows of a message: its row, its comments and its wakes. */
  async function sides(p: Awaited<ReturnType<typeof linkedPerson>>, messageId: string) {
    const own = await outboxRow(s1, messageId);
    const [there] = await s2.db.select().from(primaryAgentLinkMessages).where(eq(primaryAgentLinkMessages.messageId, messageId));
    return { sender: [own.state, own.reason], receiver: there?.state ?? null,
      copies: (await threadComments(s2, p.link2)).filter((comment) => marker(comment)?.messageId === messageId).length, wakes: (await wakes(s2, p.agentTwo)).length };
  }

  it.each(["before the stop", "during the stop"])("does not call a message cancelled when the other server took it and its answer was lost %s", async (when) => {
    const p = await linkedPerson(when === "before the stop" ? "mona" : "nils");
    const input = { body: "Did the parcel come?", idempotencyKey: "lost-answer" };
    s2.beforeAnswer(async (kind) => {
      if (kind !== "message") return false;
      if (when === "during the stop") expect((await own(s1, w.a1, p.one, p.link1, "stop")).status).toBe(200);
      return true;
    });
    let sent;
    try { sent = await send(s1, p.run, p.link1, input); } finally { s2.beforeAnswer(null); }
    if (when === "before the stop") expect((await own(s1, w.a1, p.one, p.link1, "stop")).status).toBe(200);
    const id = sent.body.messageId as string;
    // The sender does not know, and says so; the other server has it.
    expect(await sides(p, id)).toEqual({ sender: ["not_confirmed", "may_have_arrived"], receiver: "delivered", copies: 1, wakes: 1 });
    const copy = (await threadComments(s1, p.link1)).find((comment) => marker(comment)?.messageId === id);
    expect(marker(copy!)).toMatchObject({ state: "not_confirmed" });
    // Nothing leaves while the link is stopped, also when somebody looks again.
    let calls = 0;
    s2.beforeAnswer(async (kind) => { if (kind === "message") calls += 1; return false; });
    try {
      await s1.db.update(primaryAgentLinkMessages).set({ nextAttemptAt: new Date(0) }).where(eq(primaryAgentLinkMessages.messageId, id));
      type Work = Parameters<Parameters<typeof startPrimaryAgentLinkMessageWork>[1]["register"]>[1];
      let work: Work | undefined;
      startPrimaryAgentLinkMessageWork(s1.db, { register: ((_queue: string, registered: Work) => { work = registered; return {}; }) as never },
        { wakeup: heartbeatService(s1.db).wakeup as never });
      await work!.run(new AbortController().signal);
      await send(s1, p.run, p.link1, input);
      expect(calls).toBe(0);
      expect((await sides(p, id)).sender).toEqual(["not_confirmed", "may_have_arrived"]);
      // Open again: one question, and both sides read the same.
      expect((await own(s1, w.a1, p.one, p.link1, "restart")).status).toBe(200);
      const asked = await send(s1, p.run, p.link1, input);
      expect(asked.body, JSON.stringify(asked.body)).toMatchObject({ messageId: id, state: "delivered", replayed: true });
    } finally { s2.beforeAnswer(null); }
    expect(await sides(p, id)).toEqual({ sender: ["delivered", null], receiver: "delivered", copies: 1, wakes: 1 });
  });

  it("does not call a message cancelled when a proxy's own page came in place of the other server's yes", async () => {
    const p = await linkedPerson("tilda");
    const input = { body: "Is the key under the mat?", idempotencyKey: "proxy-page" };
    s2.beforeAnswer(async (kind) => kind === "message" ? "page" : false);
    let sent;
    try { sent = await send(s1, p.run, p.link1, input); } finally { s2.beforeAnswer(null); }
    const id = sent.body.messageId as string;
    expect((await own(s1, w.a1, p.one, p.link1, "stop")).status).toBe(200);
    expect(await sides(p, id)).toEqual({ sender: ["not_confirmed", "may_have_arrived"], receiver: "delivered", copies: 1, wakes: 1 });
    expect((await own(s1, w.a1, p.one, p.link1, "restart")).status).toBe(200);
    expect((await send(s1, p.run, p.link1, input)).body).toMatchObject({ messageId: id, state: "delivered" });
    expect(await sides(p, id)).toEqual({ sender: ["delivered", null], receiver: "delivered", copies: 1, wakes: 1 });
  });

  it("a message without an answer that the other server never got ends cancelled after a stop and a restart, and does not arrive", async () => {
    const p = await linkedPerson("oona");
    const input = { body: "Is the gate locked?", idempotencyKey: "never-got" };
    // Something between the servers takes the call and passes nothing on.
    await s2.close();
    const swallow = createServer((req) => { req.on("data", () => undefined); req.on("end", () => req.socket.destroy()); });
    swallow.listen(Number(new URL(s2.origin).port), "127.0.0.1");
    await once(swallow, "listening");
    let sent;
    try { sent = await send(s1, p.run, p.link1, input); } finally {
      swallow.closeAllConnections();
      await new Promise<void>((resolve) => swallow.close(() => resolve()));
      await s2.reopen();
    }
    const id = sent.body.messageId as string;
    expect((await own(s1, w.a1, p.one, p.link1, "stop")).status).toBe(200);
    expect(await sides(p, id)).toEqual({ sender: ["not_confirmed", "may_have_arrived"], receiver: null, copies: 0, wakes: 0 });
    expect((await own(s1, w.a1, p.one, p.link1, "restart")).status).toBe(200);
    const asked = await send(s1, p.run, p.link1, input);
    expect(asked.body, JSON.stringify(asked.body)).toMatchObject({ messageId: id, state: "cancelled", reason: "stop_generation_changed" });
    expect(await sides(p, id)).toEqual({ sender: ["cancelled", "stop_generation_changed"], receiver: null, copies: 0, wakes: 0 });
  });

  /** One pass of the outbox worker, as a server that has just started runs it. */
  async function workOnce(s: TestServer) {
    type Work = Parameters<Parameters<typeof startPrimaryAgentLinkMessageWork>[1]["register"]>[1];
    let work: Work | undefined;
    startPrimaryAgentLinkMessageWork(s.db, { register: ((_queue: string, registered: Work) => { work = registered; return {}; }) as never },
      { wakeup: heartbeatService(s.db).wakeup as never });
    await work!.run(new AbortController().signal);
  }

  it("still says that a message may have arrived when a day has passed without a word, and tries it no more", async () => {
    const p = await linkedPerson("petra");
    s2.beforeAnswer(async (kind) => kind === "message");
    let id: string;
    try {
      id = (await send(s1, p.run, p.link1, { body: "Did the parcel come?", idempotencyKey: "a-day" })).body.messageId;
      await s1.db.update(primaryAgentLinkMessages).set({ deadlineAt: new Date(0) }).where(eq(primaryAgentLinkMessages.messageId, id));
      await workOnce(s1);
      const left = { state: "not_confirmed", reason: "may_have_arrived", nextAttemptAt: null, deadlineAt: null, inFlightAt: null };
      expect(await outboxRow(s1, id)).toMatchObject(left);
      // Its sender may ask again. Without an answer it is left as before, not tried for another day.
      const again = await send(s1, p.run, p.link1, { body: "Did the parcel come?", idempotencyKey: "a-day" });
      expect(again.body).toMatchObject({ state: "not_confirmed", reason: "may_have_arrived" });
      expect(await outboxRow(s1, id)).toMatchObject(left);
    } finally { s2.beforeAnswer(null); }
    const known = await send(s1, p.run, p.link1, { body: "Did the parcel come?", idempotencyKey: "a-day" });
    expect(known.body).toMatchObject({ state: "delivered" });
    expect(await sides(p, id)).toMatchObject({ receiver: "delivered", copies: 1, wakes: 1 });
  });

  it("asks again about a message that may have arrived after the link had to be re-issued", async () => {
    const p = await linkedPerson("ulla");
    const input = { body: "Is the shop open?", idempotencyKey: "reissue" };
    s2.beforeAnswer(async (kind) => kind === "message");
    let id: string;
    try { id = (await send(s1, p.run, p.link1, input)).body.messageId; } finally { s2.beforeAnswer(null); }
    await s1.db.update(primaryAgentLinks).set({ reissueNeededAt: new Date() }).where(eq(primaryAgentLinks.id, p.link1));
    await s1.db.update(primaryAgentLinkMessages).set({ nextAttemptAt: new Date(0) }).where(eq(primaryAgentLinkMessages.messageId, id));
    await workOnce(s1);
    // Nothing is sent now, but it is looked at again by itself.
    const resting = await outboxRow(s1, id);
    expect([resting.state, resting.reason, resting.nextAttemptAt !== null]).toEqual(["not_confirmed", "may_have_arrived", true]);
    expect((await request(s1.origin).post(`/api/companies/${w.a1}/primary-agent-links/${p.link1}/reissue`).set(asPerson(w.admin1)).send({})).status).toBe(200);
    await s1.db.update(primaryAgentLinkMessages).set({ nextAttemptAt: new Date(0) }).where(eq(primaryAgentLinkMessages.messageId, id));
    await workOnce(s1);
    await expect.poll(async () => (await sides(p, id)).sender, { timeout: 10_000 }).toEqual(["delivered", null]);
    expect(await sides(p, id)).toMatchObject({ copies: 1, wakes: 1 });
  });

  it.each(["a message that never left", "one that may have arrived"])("sends nothing from a task that became private while the message waited: %s", async (which) => {
    const left = which === "one that may have arrived";
    const p = await linkedPerson(left ? "sven" : "runa");
    const input = { body: "The offer for the new office is ready.", idempotencyKey: "became-private" };
    if (left) s2.beforeAnswer(async (kind) => kind === "message");
    else await s2.close();
    let sent;
    try { sent = await send(s1, p.run, p.link1, input); } finally { if (left) s2.beforeAnswer(null); else await s2.reopen(); }
    const id = sent.body.messageId as string;
    expect(await outboxRow(s1, id)).toMatchObject({ state: "not_confirmed", reason: left ? "may_have_arrived" : null });
    const closed = await request(s1.origin).patch(`/api/issues/${p.run.issueId}`).set(asPerson(p.one)).send({ visibility: "private" });
    expect([closed.status, closed.body.visibility], JSON.stringify(closed.body)).toEqual([200, "private"]);
    const calls: string[] = [];
    s2.beforeAnswer(async (kind) => { calls.push(kind); return false; });
    const dueAgain = async () => {
      await s1.db.update(primaryAgentLinkMessages).set({ nextAttemptAt: new Date(0) }).where(eq(primaryAgentLinkMessages.messageId, id));
      await workOnce(s1);
    };
    // Whether the other server has it is known only there: that one is never called cancelled.
    const end = left ? { state: "not_confirmed", reason: "may_have_arrived", nextAttemptAt: null, inFlightAt: null }
      : { state: "cancelled", reason: "source_private", nextAttemptAt: null, inFlightAt: null };
    try {
      await dueAgain();
      expect(await outboxRow(s1, id)).toMatchObject(end);
      const again = await send(s1, p.run, p.link1, input);
      expect([again.status, again.body.code]).toEqual([403, "source_private"]);
      expect(calls).toEqual([]);
      // Also after a stop and a restart, when the other server would be asked once more. Only those two are told to it.
      if (left) {
        expect((await own(s1, w.a1, p.one, p.link1, "stop")).status).toBe(200);
        expect((await own(s1, w.a1, p.one, p.link1, "restart")).status).toBe(200);
        await dueAgain();
        expect(await outboxRow(s1, id)).toMatchObject(end);
        expect(calls).not.toContain("message");
      }
    } finally { s2.beforeAnswer(null); }
    const copy = (await threadComments(s1, p.link1)).find((comment) => marker(comment)?.messageId === id);
    expect(marker(copy!)).toMatchObject({ state: end.state });
    expect(await sides(p, id)).toMatchObject(left ? { receiver: "delivered", copies: 1, wakes: 1 } : { receiver: null, copies: 0, wakes: 0 });
  });

  it("greets a server that does not confirm ever more rarely while a message waits for it", async () => {
    const p = await linkedPerson("quinn");
    // The message waits because the other server is down. Then this side has to greet that server first, and gets no answer.
    await s2.close();
    let sent;
    try { sent = await send(s1, p.run, p.link1, { body: "Are you there?", idempotencyKey: "greeting" }); } finally { await s2.reopen(); }
    const id = sent.body.messageId as string;
    expect(await outboxRow(s1, id)).toMatchObject({ state: "not_confirmed", reason: null });
    await s1.db.update(primaryAgentLinks).set({ confirmedGeneration: null }).where(eq(primaryAgentLinks.id, p.link1));
    s2.beforeAnswer(async (kind) => kind === "hello");
    const waits: number[] = [];
    try {
      for (let n = 0; n < 4; n += 1) {
        await s1.db.update(primaryAgentLinkMessages).set({ nextAttemptAt: new Date(0) }).where(eq(primaryAgentLinkMessages.messageId, id));
        const before = Date.now();
        await workOnce(s1);
        const row = await outboxRow(s1, id);
        expect(row.state).toBe("not_confirmed");
        waits.push(Math.round((row.nextAttemptAt!.getTime() - before) / 60_000));
      }
    } finally { s2.beforeAnswer(null); }
    // The server's own worker may take one of these passes; the waits still only grow, from two minutes to an hour and more.
    expect(waits.every((wait, n) => n === 0 || wait >= waits[n - 1]!) && waits.at(-1)! >= 60, JSON.stringify(waits)).toBe(true);
  });

  it("refuses a message whose statement ran out while it waited for the link, and delivers it once with the next try", async () => {
    const p = await linkedPerson("rosa");
    const input = { body: "Is it raining there?", idempotencyKey: "ran-out" };
    const { sending } = await s2.db.$client.begin(async (tx) => {
      await tx.unsafe("select id from primary_agent_links where id = $1 for update", [p.link2]);
      const [{ pid }] = await tx.unsafe("select pg_backend_pid() as pid") as unknown as Array<{ pid: number }>;
      const sending = send(s1, p.run, p.link1, input).then((res) => res);
      await vi.waitFor(async () => {
        const [waiting] = await s2.db.$client.unsafe("select count(*)::int as n from pg_stat_activity where $1 = any(pg_blocking_pids(pid))", [pid]) as unknown as Array<{ n: number }>;
        expect(waiting?.n).toBeGreaterThan(0);
      }, { timeout: 5_000, interval: 50 });
      vi.useFakeTimers({ toFake: ["Date"], now: Date.now() + 100_000 });
      return { sending };
    });
    try {
      const late = await sending;
      expect([late.status, late.body.state], JSON.stringify(late.body)).toEqual([201, "not_confirmed"]);
      expect((await sides(p, late.body.messageId)).receiver).toBeNull();
    } finally { vi.useRealTimers(); }
    const again = await send(s1, p.run, p.link1, input);
    expect(again.body, JSON.stringify(again.body)).toMatchObject({ state: "delivered", replayed: true });
    expect(await sides(p, again.body.messageId)).toMatchObject({ copies: 1, wakes: 1 });
  });

  it("leaves the agent's row free while a send waits for the thread, as a run that starts needs it", async () => {
    const p = await linkedPerson("sven");
    expect((await send(s1, p.run, p.link1, { body: "First.", idempotencyKey: "first" })).body.state).toBe("delivered");
    const thread = (await threadOf(s1, p.link1))!;
    const { sending } = await s1.db.$client.begin(async (tx) => {
      // A run that starts in the thread holds its task's row, and then asks for its agent's.
      await tx.unsafe("select id from issues where id = $1 for update", [thread]);
      const [{ pid }] = await tx.unsafe("select pg_backend_pid() as pid") as unknown as Array<{ pid: number }>;
      const sending = send(s1, p.run, p.link1, { body: "Second.", idempotencyKey: "second" }).then((res) => res);
      await vi.waitFor(async () => {
        const [waiting] = await s1.db.$client.unsafe("select count(*)::int as n from pg_stat_activity where $1 = any(pg_blocking_pids(pid))", [pid]) as unknown as Array<{ n: number }>;
        expect(waiting?.n).toBeGreaterThan(0);
      }, { timeout: 5_000, interval: 50 });
      expect(await tx.unsafe("select id from agents where id = $1 for share nowait", [p.agentOne])).toHaveLength(1);
      return { sending };
    });
    expect((await sending).body.state).toBe("delivered");
  });

  it("leaves its run's row free while a send waits for the run's task, as a reply that is being published needs it", async () => {
    const p = await linkedPerson("nils");
    const [run] = await s1.db.select({ task: heartbeatRuns.issueId, context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(eq(heartbeatRuns.id, p.run.runId));
    const task = run!.task ?? (run!.context as { issueId: string }).issueId;
    const { sending } = await s1.db.$client.begin(async (tx) => {
      // The product's order everywhere: a run whose reply is being published holds its task, and then writes to its own row.
      await tx.unsafe("select id from issues where id = $1 for update", [task]);
      const [{ pid }] = await tx.unsafe("select pg_backend_pid() as pid") as unknown as Array<{ pid: number }>;
      const sending = send(s1, p.run, p.link1, { body: "On my way.", idempotencyKey: "while-published" }).then((res) => res);
      await vi.waitFor(async () => {
        const [waiting] = await s1.db.$client.unsafe("select count(*)::int as n from pg_stat_activity where $1 = any(pg_blocking_pids(pid))", [pid]) as unknown as Array<{ n: number }>;
        expect(waiting?.n).toBeGreaterThan(0);
      }, { timeout: 5_000, interval: 50 });
      expect(await tx.unsafe("select id from heartbeat_runs where id = $1 for no key update nowait", [p.run.runId])).toHaveLength(1);
      return { sending };
    });
    expect((await sending).body.state).toBe("delivered");
  });

  it("a failed statement leaves this layer without the message, whichever road called", async () => {
    const p = await linkedPerson("lou");
    await s1.db.execute(sql`create function refuse_zinnia() returns trigger language plpgsql as $$ begin
      if new.body like '%Zinnia%' then raise exception 'made-up storage fault'; end if; return new; end $$`);
    await s1.db.execute(sql`create trigger refuse_zinnia before insert on issue_comments for each row execute function refuse_zinnia()`);
    try {
      const failed = await sendPrimaryAgentLinkMessage(s1.db, { companyId: w.a1, agentId: p.agentOne, runId: p.run.runId }, p.link1,
        { body: "Zinnia is the word.", idempotencyKey: "fault" }).then(() => null, (error: Error) => error);
      expect(failed).toBeInstanceOf(Error);
      expect([failed!.message, String(failed!.stack).includes("Zinnia"), failed!.cause]).toEqual(["Request failed", false, undefined]);
    } finally {
      await s1.db.execute(sql`drop trigger refuse_zinnia on issue_comments`);
    }
  });

  it("the same person with a new key gets a fresh session, and both messages reach their agent", async () => {
    const p = await linkedPerson("mia");
    // Stands in for the provider's command: it closes the thread with its own run's key and says which session it went on with.
    const turns = await turnsOf(p.agentTwo, `
      if (process.argv.includes("--version")) { console.log("2.1.286 (Claude Code)"); process.exit(0); }
      const at = process.argv.indexOf("--resume"), resumed = at > 0 ? process.argv[at + 1] : null;
      const session_id = resumed ?? require("node:crypto").randomUUID();
      const { TEST_SERVER, TURNS, PAPERCLIP_API_KEY, PAPERCLIP_RUN_ID, PAPERCLIP_TASK_ID } = process.env;
      void fetch(TEST_SERVER + "/api/issues/" + PAPERCLIP_TASK_ID, { method: "PATCH", body: JSON.stringify({ status: "done" }),
        headers: { authorization: "Bearer " + PAPERCLIP_API_KEY, "x-paperclip-run-id": PAPERCLIP_RUN_ID, "content-type": "application/json" },
      }).then((answer) => {
        require("node:fs").appendFileSync(TURNS, [answer.status, resumed ? "resumed" : "fresh", session_id].join(" ") + "\\n");
        console.log(JSON.stringify({ type: "system", subtype: "init", session_id, model: "made-up-model" }));
        console.log(JSON.stringify({ type: "result", session_id, result: "Finished.", usage: { input_tokens: 1, cache_read_input_tokens: 0, output_tokens: 1 } }));
      });`, "claude_local");
    try {
      const save = (apiKey: string, connectionId?: string) => aiConnectionService(s2.db).save(w.b1, p.two, { provider: "anthropic", method: "api_key",
        ownership: "shared", name: "Made up", apiKey, agentIds: [], allAgents: true, ...(connectionId ? { connectionId } : {}) } as never, apiKey);
      const saved = await save("made-up-first");
      await s2.db.update(agents).set({
        runtimeConfig: { aiConnection: { provider: "anthropic", method: "api_key", mode: "shared", ...saved }, heartbeat: { wakeOnDemand: true } },
      }).where(eq(agents.id, p.agentTwo));
      const deliver = async (key: string) => {
        const before = (await turns()).length;
        expect((await send(s1, p.run, p.link1, { body: `Message ${key}`, idempotencyKey: key })).body.state).toBe("delivered");
        await expect.poll(async () => (await turns()).length, { timeout: 20_000 }).toBe(before + 1);
        await heartbeatService(s2.db).drainActiveRunExecutions();
      };
      await deliver("first");
      await save("made-up-second", saved.connectionId);
      await deliver("after the new key");
      await deliver("and again");
      const [first, second, third] = (await turns()).map((line) => line.split(" "));
      expect([first, second, third].map((turn) => turn!.slice(0, 2))).toEqual([["200", "fresh"], ["200", "fresh"], ["200", "resumed"]]);
      expect(third![2], "the same key goes on with its session").toBe(second![2]);
      const kept = await s2.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, p.agentTwo));
      expect(kept.map((run) => [run.status, run.responsibleUserId])).toEqual(kept.map(() => ["succeeded", p.two]));
    } finally {
      await heartbeatService(s2.db).drainActiveRunExecutions();
    }
  }, 90_000);

  it("delivers a message once when the answer that made its link was lost after the hello, and the agent sends it again", async () => {
    const one = await person(s1, "ned"), two = await person(s2, "ned");
    await member(s1, w.a1, one);
    await member(s2, w.b1, two);
    const agentOne = await agent(s1, w.a1, "Ned's agent", [one]), agentTwo = await agent(s2, w.b1, "Ned's agent", [two]);
    const run = await liveRun(s1, { companyId: w.a1, agentId: agentOne, responsibleUserId: one, keyUserId: one });
    const claim = async () => (await request(s2.origin).post(`/api/companies/${w.b1}/primary-agent-account-links/claims`).set(asPerson(two))
      .send({ peer: { server: s1.origin, companyId: w.a1, userId: one } })).body.claimToken as string;
    const link = async (claimToken: string) => request(s1.origin).post(`/api/companies/${w.a1}/primary-agent-account-links`).set(asPerson(one))
      .send({ peer: { server: s2.origin, companyId: w.b1, userId: two }, claimToken });
    const own = async () => (await s1.db.select().from(primaryAgentLinks).where(eq(primaryAgentLinks.userId, one)))[0];
    const words = { body: "Which day suits you?", idempotencyKey: "once" };
    // The other server has said hello: both sides are open. Only now, before its answer to the claim is lost, the agent sends.
    let first: { status: number; body: { state?: string; messageId?: string } } | undefined;
    s2.beforeAnswer(async (kind) => {
      if (kind !== "account_link" || first) return false;
      const sent = await send(s1, run, (await own())!.id, words);
      first = { status: sent.status, body: sent.body };
      return true;
    });
    const made = await link(await claim());
    s2.beforeAnswer(null);
    expect({ status: first?.status, state: first?.body.state }).toEqual({ status: 201, state: "delivered" });
    if (made.status >= 400) expect((await link(await claim())).status).toBeLessThan(300);
    const again = await send(s1, run, (await own())!.id, words);
    expect({ status: again.status, body: again.body }).toMatchObject({ status: 200, body: { state: "delivered", replayed: true, messageId: first?.body.messageId } });
    const [there] = await s2.db.select().from(primaryAgentLinks).where(eq(primaryAgentLinks.userId, two));
    expect((await threadComments(s2, there!.id)).map((comment) => comment.body)).toEqual([words.body]);
    expect(await wakes(s2, agentTwo)).toHaveLength(1);
  });

  it("reads link wake receipts only in the receiving company and refuses a colliding id", async () => {
    const p = await linkedPerson(randomUUID(), { wakeOnDemand: true, maxConcurrentRuns: 1 });
    const other = await company(s2, randomUUID());
    const otherAgent = await agent(s2, other, randomUUID());
    const { wakeup } = heartbeatService(s2.db);
    const coordinator = { register: (() => ({})) as never };
    let foreign: typeof agentWakeupRequests.$inferSelect | undefined;
    const refusals: unknown[] = [];
    // Keep the server's worker. At the first wake, occupy its exact id before calling the real heartbeat.
    startPrimaryAgentLinkMessageWork(s2.db, coordinator, { async wakeup(agentId, options) {
      const request = (options as Parameters<typeof wakeup>[1])?.durablePrimaryAgentLinkRequest;
      if (!request || agentId !== p.agentTwo || foreign) return wakeup(agentId, options);
      [foreign] = await s2.db.insert(agentWakeupRequests).values({
        id: request.id, companyId: other, agentId: otherAgent, source: "automation", status: "skipped",
      }).returning();
      // The current attempt has started. The next worker pass must expire it without asking again.
      await s2.db.update(primaryAgentLinkMessages).set({ createdAt: sql`now() - interval '25 hours'` }).where(and(
        eq(primaryAgentLinkMessages.companyId, w.b1), eq(primaryAgentLinkMessages.wakeRequestId, request.id),
      ));
      try { return await wakeup(agentId, options); }
      catch (error) { refusals.push(error); throw error; }
    } });

    const reads: Array<{ id: unknown; scoped: boolean }> = [];
    const previous = s2.db.$client.options.debug;
    s2.db.$client.options.debug = (_connection, query, params) => {
      const where = /from "agent_wakeup_requests" where (.+?) limit /i.exec(query)?.[1];
      const id = where?.match(/"agent_wakeup_requests"\."id" = \$(\d+)/)?.[1];
      if (!where || !id) return;
      const scope = where.match(/"agent_wakeup_requests"\."company_id" = \$(\d+)/)?.[1];
      reads.push({ id: params[Number(id) - 1], scoped: !!scope && / and /i.test(where) && params[Number(scope) - 1] === w.b1 });
    };
    try {
      const collision = await send(s1, p.run, p.link1, { body: "Is it ready?", idempotencyKey: randomUUID() });
      expect(collision.body.state).toBe("delivered");
      expect(refusals).toMatchObject([{ status: 409, message: "Primary agent link wake receipt was reused for another message." }]);
      await expect.poll(() => outboxRow(s2, collision.body.messageId), { timeout: 10_000 }).toMatchObject({
        wakeRequestId: foreign!.id, attempts: 1, wakeState: "skipped", reason: "wake_expired",
      });
      expect(await s2.db.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, other), eq(agentWakeupRequests.id, foreign!.id),
      ))).toEqual([foreign]);
      expect(await s2.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, p.agentTwo))).toEqual([]);
      expect(await s2.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, p.agentTwo))).toEqual([]);

      // Keep the good wake queued so no adapter or recovery work can race the readback.
      await liveRun(s2, { companyId: w.b1, agentId: p.agentTwo, responsibleUserId: p.two, keyUserId: p.two });
      const input = { body: "What remains?", idempotencyKey: randomUUID() };
      const first = await send(s1, p.run, p.link1, input);
      const repeat = await send(s1, p.run, p.link1, input);
      expect(first).toMatchObject({ status: 201, body: { state: "delivered", replayed: false } });
      expect(repeat).toMatchObject({ status: 200, body: { messageId: first.body.messageId, state: "delivered", replayed: true } });
      const saved = await wakes(s2, p.agentTwo);
      expect(saved).toMatchObject([{ companyId: w.b1, payload: { messageId: first.body.messageId } }]);
      for (const id of [foreign!.id, saved[0]!.id]) {
        const scoped = reads.filter((read) => read.id === id).map((read) => read.scoped);
        expect(scoped).not.toContain(false);
        expect(scoped.length).toBeGreaterThanOrEqual(2);
      }
    } finally {
      s2.db.$client.options.debug = previous;
      startPrimaryAgentLinkMessageWork(s2.db, coordinator, { wakeup });
    }
  });
});
