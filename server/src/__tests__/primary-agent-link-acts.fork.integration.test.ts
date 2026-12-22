// test-budget:allow-standalone-db: two servers in one process, each with its own embedded database and 127.0.0.1 listener, talking real HTTP
//
// Acts over a link between one person's primary agents on two servers: a primary agent on server A reads and changes
// the model of the same person's primary agent on server B, and reads that agent's last run. Everything is driven
// through the servers' own entry points: instance admins sign in to make the links and turn the switches, people sign
// in to write in their chats and to stop their links, and each primary agent calls its own routes with the token of its
// live run. Server B is reached through a pass-through proxy at B's public address, which can drop one answer, so a
// lost answer happens on the real HTTP path. What each server stored is read back from its own routes and database.
import { createHash, generateKeyPairSync, randomBytes, randomUUID, sign, type KeyObject } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer, request as httpRequest, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, desc, eq, gte, inArray, isNotNull, sql } from "drizzle-orm";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  activityLog, agentApiKeys, agentRuntimeState, agentSessionGoalActions, agentTaskSessions, agentWakeupRequests, agents, approvals, authUsers,
  companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, instanceUserRoles, issueComments, issues, primaryAgentLinkActs,
  primaryAgentLinks, runIdentityContexts, userCompanyPreferences, type Db,
} from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { createApp } from "../app.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const SESSION_HEADER = "x-test-session-user";
const EXCHANGE = "/api/primary-agent-link-exchange";
const M1 = "gpt-5.2";
const M2 = "gpt-5.4";
const M3 = "gpt-5.4-mini";
const env = {
  PAPERCLIP_PRIMARY_AGENT_LINKS_ALLOW_INSECURE_LOOPBACK: "true",
  PAPERCLIP_SECRETS_MASTER_KEY: randomBytes(32).toString("hex"),
  PAPERCLIP_AGENT_JWT_SECRET: randomBytes(32).toString("hex"),
} as const;

type TestServer = {
  name: string; db: Db; app: Awaited<ReturnType<typeof createApp>>; origin: string; connectionString: string;
  /** Starts another server process's app on the same database, as a restart does; returns how to stop it. */
  restart(): Promise<() => Promise<void>>;
  stop(): Promise<void>;
};

/**
 * A pass-through proxy at server B's public address; `dropNextActAnswer` lets B answer one act, then cuts the reply.
 * `holdNextAct` keeps one act in transit, so A gets no answer and B sees it only when the test delivers it.
 * `beforeNextRun` takes a step while the next run of an act is on its way to B; its `copy` delivers that run a first time.
 * `holdNextStatusAnswer` keeps B's answer to the next status query until the returned `release` lets it go on to A.
 */
type Proxy = { origin: string; dropNextActAnswer(): void; dropped(): number; holdNextAct(): void;
  deliverHeldAct(): Promise<{ status: number; body: any }>;
  beforeNextRun(step: (copy: () => Promise<{ status: number; body: any }>) => Promise<unknown>): void;
  holdNextStatusAnswer(): Promise<{ result: string; release(): void }>; close(): Promise<void> };

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("acts over a link between a person's primary agents on two servers", () => {
  const previousEnv: Record<string, string | undefined> = {};
  let a: TestServer;
  let b: TestServer;
  let proxy: Proxy;
  let counter = 0;

  async function listen(server: Server) {
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    return (server.address() as AddressInfo).port;
  }

  async function startProxy(): Promise<{ proxy: Proxy; setTarget(port: number): void }> {
    let target = 0;
    let dropNext = false;
    let droppedCount = 0;
    let holdNext = false;
    type SentAct = { assertion: string; body: Buffer };
    let held: SentAct | null = null;
    let beforeRun: Parameters<Proxy["beforeNextRun"]>[0] | null = null;
    let statusAnswer: ((held: { result: string; release(): void }) => void) | null = null;
    const deliver = async (sent: SentAct) => {
      const res = await fetch(`http://127.0.0.1:${target}${EXCHANGE}`, { method: "POST",
        headers: { "content-type": "application/json", "Paperclip-Primary-Agent-Link-Assertion": sent.assertion }, body: new Uint8Array(sent.body) });
      return { status: res.status, body: await res.json() };
    };
    const server = createServer((req, res) => {
      const chunks: Buffer[] = [];
      req.on("data", (chunk: Buffer) => chunks.push(chunk));
      req.on("end", async () => {
        const body = Buffer.concat(chunks);
        let isAct = false;
        let isRun = false;
        if (req.url === EXCHANGE) {
          try {
            const envelope = JSON.parse(body.toString("utf8"));
            isAct = envelope.kind === "act";
            isRun = isAct && envelope.attempt === "run";
          } catch { isAct = false; }
        }
        const sent = { assertion: String(req.headers["paperclip-primary-agent-link-assertion"]), body };
        if (isAct && holdNext) {
          holdNext = false;
          held = sent;
          res.socket?.destroy();
          return;
        }
        if (isRun && beforeRun) {
          const step = beforeRun;
          beforeRun = null;
          await step(() => deliver(sent));
        }
        const upstream = httpRequest({ host: "127.0.0.1", port: target, method: req.method, path: req.url, headers: req.headers }, (answer) => {
          const parts: Buffer[] = [];
          answer.on("data", (chunk: Buffer) => parts.push(chunk));
          answer.on("end", () => {
            if (isAct && dropNext) {
              // B ran the act and answered; the answer never reaches A.
              dropNext = false;
              droppedCount += 1;
              res.socket?.destroy();
              return;
            }
            const release = () => {
              res.writeHead(answer.statusCode ?? 502, answer.headers);
              res.end(Buffer.concat(parts));
            };
            if (isAct && !isRun && statusAnswer) {
              const held = statusAnswer;
              statusAnswer = null;
              held({ result: JSON.parse(Buffer.concat(parts).toString("utf8")).result, release });
              return;
            }
            release();
          });
        });
        upstream.on("error", () => { res.socket?.destroy(); });
        upstream.end(body);
      });
    });
    const port = await listen(server);
    return {
      setTarget: (value) => { target = value; },
      proxy: {
        origin: `http://127.0.0.1:${port}`,
        dropNextActAnswer: () => { dropNext = true; },
        dropped: () => droppedCount,
        holdNextAct: () => { holdNext = true; },
        deliverHeldAct: () => deliver(held!),
        beforeNextRun: (step) => { beforeRun = step; },
        holdNextStatusAnswer: () => new Promise((resolve) => { statusAnswer = resolve; }),
        close: async () => { server.closeAllConnections(); await new Promise<void>((resolve) => server.close(() => resolve())); },
      },
    };
  }

  async function startServer(name: string, publicOrigin?: string): Promise<TestServer & { port: number }> {
    const database = await startEmbeddedPostgresTestDatabase(`primary-agent-link-acts-${name}-`, { localOnly: true });
    const db = createDb(database.connectionString);
    const directory = await mkdtemp(join(tmpdir(), `primary-agent-link-acts-${name}-`));
    const http = createServer();
    const port = await listen(http);
    const origin = publicOrigin ?? `http://127.0.0.1:${port}`;
    const options = {
      uiMode: "none", serverPort: port, bindHost: "127.0.0.1", allowedHostnames: ["127.0.0.1"],
      deploymentMode: "authenticated", deploymentExposure: "private", authReady: true, companyDeletionEnabled: false,
      authPublicBaseUrl: origin, managedPluginAutoInstall: [], serverMetricsEnabled: false,
      storageService: createStorageService(createLocalDiskStorageProvider(directory)),
      // Exercise both server policies through real routes: B resets and A refuses.
      primaryAgentLinkSessionMode: name === "a" ? "refuse" : "reset",
      decisionServiceOptions: { wakeOriginAgent: async () => null },
      resolveSession: async (req) => {
        const userId = req.header(SESSION_HEADER);
        return userId ? { session: { id: `session-${userId}`, userId }, user: { id: userId, name: names.get(userId) ?? "Made-up person", email: `${userId}@example.test` } } as never : null;
      },
    } as Parameters<typeof createApp>[1];
    const app = await createApp(db, options);
    await app.locals.bundledPluginsStartup;
    http.on("request", app);
    return {
      name, db, app, origin, port, connectionString: database.connectionString,
      async restart() {
        const again = createDb(database.connectionString);
        const second = await createApp(again, options);
        await second.locals.bundledPluginsStartup;
        return async () => {
          await second.locals.paperclipShutdown?.();
          await again.$client.end({ timeout: 5 });
        };
      },
      async stop() {
        http.closeAllConnections();
        await new Promise<void>((resolve) => http.close(() => resolve()));
        await app.locals.paperclipShutdown?.();
        await db.$client.end({ timeout: 5 });
        await database.cleanup();
        await rm(directory, { recursive: true, force: true });
      },
    };
  }

  // ---- Made-up people, companies and agents ----

  const names = new Map<string, string>();
  async function person(s: TestServer, label: string) {
    const id = `${label.toLowerCase()}-${randomUUID().slice(0, 8)}`;
    names.set(id, label);
    await s.db.insert(authUsers).values({ id, name: label, email: `${id}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    return id;
  }
  async function instanceAdmin(s: TestServer) {
    const id = await person(s, "Admin");
    await s.db.insert(instanceUserRoles).values({ userId: id, role: "instance_admin" });
    return id;
  }
  async function company(s: TestServer, name: string) {
    const id = randomUUID();
    await s.db.insert(companies).values({ id, name, issuePrefix: `X${id.replaceAll("-", "").slice(0, 7).toUpperCase()}` });
    return id;
  }
  async function member(s: TestServer, companyId: string, userId: string, role: "owner" | "operator" = "operator") {
    await s.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: role, status: "active" });
  }
  /** An agent; when `primaryFor` names a person, it is that person's current primary agent in the company. */
  async function agent(s: TestServer, companyId: string, name: string, primaryFor?: string, runner = false) {
    const id = randomUUID();
    // No adapter runs here. An agent on server A takes wakes on demand but holds its one run slot with an earlier
    // run, so the heartbeat admits each wake and queues its run, and the test starts that run as the heartbeat would.
    await s.db.insert(agents).values({ id, companyId, name, role: "engineer", status: "idle",
      adapterType: runner ? "paperclip_runner" : "process", adapterConfig: runner ? { provider: "codex", model: M1 } : {},
      runtimeConfig: { heartbeat: runner ? { enabled: false, wakeOnDemand: false } : { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } } });
    await s.db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: id, membershipRole: "member", status: "active" })
      .onConflictDoNothing();
    if (!runner) {
      const slotTask = randomUUID();
      counter += 1;
      await s.db.insert(issues).values({ id: slotTask, companyId, issueNumber: 9000 + counter, identifier: `SLOT-${counter}`, title: "Earlier work",
        status: "in_progress", workMode: "standard", assigneeAgentId: id });
      const slotRun = randomUUID();
      await s.db.insert(heartbeatRuns).values({ id: slotRun, companyId, agentId: id, status: "running", invocationSource: "assignment",
        issueId: slotTask, startedAt: new Date(), contextSnapshot: { issueId: slotTask } });
      await s.db.update(issues).set({ executionRunId: slotRun, checkoutRunId: slotRun }).where(eq(issues.id, slotTask));
    }
    if (primaryFor) {
      await s.db.insert(userCompanyPreferences).values({ companyId, userId: primaryFor, primaryAgentId: id, primaryAgentInitialized: true })
        .onConflictDoUpdate({ target: [userCompanyPreferences.companyId, userCompanyPreferences.userId], set: { primaryAgentId: id } });
    }
    return id;
  }
  /** The run's own token, as the server gives it to the adapter when the run starts. */
  async function runToken(s: TestServer, companyId: string, agentId: string, runId: string, responsibleUserId: string) {
    const [row] = await s.db.select({ adapterType: agents.adapterType }).from(agents).where(eq(agents.id, agentId));
    return createLocalAgentJwt(agentId, companyId, row!.adapterType, runId, responsibleUserId)!;
  }
  /** A stored key of the agent's, which names a run only in a header. */
  async function agentKey(s: TestServer, companyId: string, agentId: string, responsibleUserId: string) {
    const token = `agent-${randomUUID()}`;
    await s.db.insert(agentApiKeys).values({ companyId, agentId, name: "Run key", responsibleUserId,
      keyHash: createHash("sha256").update(token).digest("hex") });
    return token;
  }

  const asPerson = (userId: string) => ({ [SESSION_HEADER]: userId, origin: "http://localhost:3100" });

  /** An instance admin gives a member their role and the grant to configure agents, through the product's member route. */
  async function grantConfigure(s: TestServer, admin: string, companyId: string, userId: string, role: "owner" | "operator") {
    const members = await request(s.origin).get(`/api/companies/${companyId}/members`).set(asPerson(admin));
    expect(members.status, JSON.stringify(members.body)).toBe(200);
    const rows = (Array.isArray(members.body) ? members.body : members.body.members) as Array<{ id: string; principalId: string }>;
    const memberId = rows.find((row) => row.principalId === userId)!.id;
    const res = await request(s.origin).patch(`/api/companies/${companyId}/members/${memberId}/role-and-grants`).set(asPerson(admin))
      .send({ membershipRole: role, grants: [{ permissionKey: "agents:configure" }] });
    expect(res.status, JSON.stringify(res.body)).toBe(200);
  }

  /** The person's own chat with their primary agent, as the product keeps it. */
  async function chatOf(s: TestServer, companyId: string, agentId: string, userId: string) {
    const [existing] = await s.db.select().from(issues).where(and(eq(issues.companyId, companyId),
      eq(issues.conversationAgentId, agentId), eq(issues.conversationUserId, userId)));
    if (existing) return existing.id;
    const id = randomUUID();
    counter += 1;
    await s.db.insert(issues).values({ id, companyId, issueNumber: 5000 + counter, identifier: `CHAT-${counter}-${id.slice(0, 6)}`,
      title: "Chat", status: "todo", workMode: "standard", assigneeAgentId: agentId, visibility: "private",
      conversationAgentId: agentId, conversationUserId: userId, conversationState: "active", responsibleUserId: userId });
    return id;
  }

  type Run = { runId: string; issueId: string; headers: Record<string, string> };

  /** Starts a run of the agent on the task, bound to the wake receipt, as the heartbeat leaves it when the run starts. */
  async function startRun(s: TestServer, input: { companyId: string; agentId: string; issueId: string; responsibleUserId: string | null;
    keyUserId: string; receiptId: string | null; context?: Record<string, unknown>; invocationSource?: string }): Promise<Run> {
    const runId = randomUUID();
    await s.db.insert(heartbeatRuns).values({ id: runId, companyId: input.companyId, agentId: input.agentId, status: "running",
      responsibleUserId: input.responsibleUserId, invocationSource: input.invocationSource ?? "on_demand", triggerDetail: "manual",
      issueId: input.issueId, wakeupRequestId: input.receiptId, startedAt: new Date(),
      contextSnapshot: { issueId: input.issueId, taskKey: input.issueId, ...input.context } });
    if (input.receiptId) {
      await s.db.update(agentWakeupRequests).set({ status: "claimed", runId, claimedAt: new Date() }).where(eq(agentWakeupRequests.id, input.receiptId));
    }
    await s.db.update(issues).set({ status: "in_progress", executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, input.issueId));
    const token = await runToken(s, input.companyId, input.agentId, runId, input.keyUserId);
    return { runId, issueId: input.issueId, headers: { authorization: `Bearer ${token}`, "x-paperclip-run-id": runId } };
  }

  /** The wake receipt a delivered chat comment leaves, as the chat's delivery asks the heartbeat for it. */
  async function chatReceipt(s: TestServer, input: { companyId: string; agentId: string; issueId: string; commentId: string;
    byType?: string; byId: string | null; reason?: string; source?: string; key?: string }) {
    const key = input.key ?? `conversation-comment:${input.commentId}`;
    const [existing] = await s.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, input.companyId),
      eq(agentWakeupRequests.idempotencyKey, key)));
    if (existing) return existing.id;
    const [row] = await s.db.insert(agentWakeupRequests).values({ companyId: input.companyId, agentId: input.agentId,
      source: input.source ?? "on_demand", triggerDetail: "manual", reason: input.reason ?? "issue_commented",
      payload: { issueId: input.issueId, commentId: input.commentId, _paperclipWakeContext: { source: "issue.comment" } }, status: "queued", idempotencyKey: key,
      requestedByActorType: input.byType ?? "user", requestedByActorId: input.byId }).returning();
    return row!.id;
  }

  /** A message sent through the server's comment route with the given sign-in. */
  async function writeAs(s: TestServer, headers: Record<string, string>, issueId: string) {
    const sent = await request(s.origin).post(`/api/issues/${issueId}/comments`).set(headers)
      .send({ body: "Please check the other company's agent.", clientRequestId: randomUUID() });
    expect(sent.status, JSON.stringify(sent.body)).toBe(201);
    return sent.body.id as string;
  }

  /**
   * The person writes in their own chat with their primary agent through the server's comment route; the run the
   * message starts is then the one that acts. `write` sends the message as the person in another way.
   */
  async function personMessageRun(s: TestServer, companyId: string, agentId: string, userId: string,
    write?: (issueId: string) => Promise<string>): Promise<Run & { commentId: string }> {
    const issueId = await chatOf(s, companyId, agentId, userId);
    // The chat's earlier turn has ended, as it has before a person writes again.
    await s.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
      .where(and(eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.status, "running")));
    await s.db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(eq(issues.id, issueId));
    const commentId = await (write ?? ((chat) => writeAs(s, asPerson(userId), chat)))(issueId);
    // The chat's delivery asked the heartbeat for a wake; the heartbeat admitted it and queued its run.
    const [receipt] = await s.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.idempotencyKey, `conversation-comment:${commentId}`)));
    expect(receipt, "the chat delivery's wake receipt").toBeDefined();
    const [queued] = receipt?.runId ? await s.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, receipt.runId)) : [];
    expect({ reason: receipt?.reason, by: receipt?.requestedByActorId, run: queued?.status, bound: queued?.wakeupRequestId })
      .toEqual({ reason: "issue_commented", by: userId, run: "queued", bound: receipt?.id });
    // It starts now, as the heartbeat starts a queued run when a slot frees.
    await s.db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, queued!.id));
    await s.db.update(issues).set({ status: "in_progress", executionRunId: queued!.id, checkoutRunId: queued!.id }).where(eq(issues.id, issueId));
    const token = await runToken(s, companyId, agentId, queued!.id, userId);
    return { runId: queued!.id, issueId, commentId, headers: { authorization: `Bearer ${token}`, "x-paperclip-run-id": queued!.id } };
  }

  async function makeLink(s: TestServer, admin: string, companyId: string, userId: string, peer: { server: string; companyId: string; userId: string; companyName: string }) {
    const res = await request(s.origin).post(`/api/companies/${companyId}/primary-agent-links`).set(asPerson(admin))
      .send({ userId, peer, checkedAt: new Date(Date.now() - 60_000).toISOString() });
    expect(res.status, JSON.stringify(res.body)).toBe(201);
    return res.body.link.id as string;
  }
  async function adminLink(s: TestServer, admin: string, companyId: string, linkId: string) {
    const res = await request(s.origin).get(`/api/companies/${companyId}/primary-agent-links`).set(asPerson(admin));
    expect(res.status).toBe(200);
    return (res.body.links as Array<{ id: string; state: string }>).find((link) => link.id === linkId)!;
  }
  async function audit(s: TestServer, admin: string, companyId: string, linkId: string) {
    const res = await request(s.origin).get(`/api/companies/${companyId}/primary-agent-links/audit`).query({ linkId, limit: 500 }).set(asPerson(admin));
    expect(res.status).toBe(200);
    return { text: JSON.stringify(res.body), events: res.body.events as Array<Record<string, any>> };
  }
  async function configuration(s: TestServer, admin: string, agentId: string) {
    const res = await request(s.origin).get(`/api/agents/${agentId}/configuration`).set(asPerson(admin));
    expect(res.status, JSON.stringify(res.body)).toBe(200);
    return res.body as { configurationRevision: string; adapterConfig: { model?: string }; status: string };
  }
  /**
   * The receiving half keeps each act statement's id for about 91 seconds and takes at most 20 at once. Before a test
   * that sends many acts on Pat's link, wait until the earlier tests' ids have expired from the receiving half's store.
   */
  async function quietLink(need: number, s: TestServer = b, half: string = w.pLinkB) {
    await vi.waitFor(async () => {
      const rows = await s.db.execute(sql`select count(*)::int as held from primary_agent_link_seen_statements
        where link_id = ${half} and kind = 'act' and expires_at > now()`) as unknown as Array<{ held: number }>;
      expect((rows[0]?.held ?? 0) + need).toBeLessThanOrEqual(18);
    }, { timeout: 120_000, interval: 1_000 });
  }
  const patOrigin = () => `Pat's Smarty on Acorn, over the link (${new URL(a.origin).host})`;
  const list = (s: TestServer, run: Run) => request(s.origin).get("/api/agents/me/primary-agent-links").set(run.headers);
  const act = (s: TestServer, run: Run, linkId: string, input: { operation: string; arguments?: Record<string, unknown>; idempotencyKey: string }) =>
    request(s.origin).post(`/api/agents/me/primary-agent-links/${linkId}/acts`).set(run.headers).send(input);
  async function inboundActs(linkId: string) {
    return b.db.select().from(primaryAgentLinkActs).where(and(eq(primaryAgentLinkActs.linkId, linkId), eq(primaryAgentLinkActs.direction, "inbound")));
  }
  /** B's own activity rows the acting primary agent wrote while an act ran, by act id. */
  async function activityOf(actId: string) {
    return b.db.select().from(activityLog).where(sql`${activityLog.details}->'viaPrimaryAgentLink'->>'actId' = ${actId}`);
  }

  // ---- The world ----
  const w = {} as {
    adminA: string; adminB: string;
    oa: string; ob: string;
    pA: string; qA: string; cyA: string; pB: string; qB: string;
    saP: string; saQ: string; saCy: string; worker: string;
    sbP: string; sbQ: string; unowned: string;
    pLinkA: string; pLinkB: string; qLinkA: string; qLinkB: string;
    oa2: string; sa2P: string; localLinkA: string; localLinkA2: string;
  };

  beforeAll(async () => {
    for (const [name, value] of Object.entries(env)) {
      previousEnv[name] = process.env[name];
      process.env[name] = value;
    }
    a = await startServer("a");
    const started = await startProxy();
    proxy = started.proxy;
    const serverB = await startServer("b", proxy.origin);
    started.setTarget(serverB.port);
    b = serverB;
    w.adminA = await instanceAdmin(a);
    w.adminB = await instanceAdmin(b);
    for (const [s, admin] of [[a, w.adminA], [b, w.adminB]] as const) {
      const res = await request(s.origin).patch("/api/instance/settings/experimental").set(asPerson(admin)).send({ enablePrimaryAgentLinks: true });
      expect(res.status, JSON.stringify(res.body)).toBe(200);
    }
    w.oa = await company(a, "Acorn");
    w.ob = await company(b, "Bluebird");
    w.pA = await person(a, "Pat");
    w.qA = await person(a, "Quinn");
    w.cyA = await person(a, "Cy");
    w.pB = await person(b, "Pat");
    w.qB = await person(b, "Quinn");
    await member(a, w.oa, w.pA, "owner");
    await member(a, w.oa, w.qA);
    await member(a, w.oa, w.cyA);
    // Pat joins Bluebird as an operator; an instance admin then makes Pat an owner with the grant to configure agents.
    await member(b, w.ob, w.pB);
    await member(b, w.ob, w.qB);
    w.saP = await agent(a, w.oa, "Pat's primary agent", w.pA);
    w.saQ = await agent(a, w.oa, "Quinn's primary agent", w.qA);
    w.saCy = await agent(a, w.oa, "Cy's primary agent", w.cyA);
    w.worker = await agent(a, w.oa, "Worker");
    w.sbP = await agent(b, w.ob, "Pat's primary agent in Bluebird", w.pB, true);
    w.sbQ = await agent(b, w.ob, "Quinn's primary agent in Bluebird", w.qB, true);
    w.unowned = await agent(b, w.ob, "Unowned test agent", undefined, true);
    // SB-Q holds an effective direct grant to configure agents, given through the product by an instance admin, since
    // what another person's primary agent may do is theirs or an instance admin's to change.
    await member(b, w.ob, w.adminB, "owner");
    // Pat and Quinn hold the grant to configure agents in Bluebird: the person's own ceiling then lets B's checks reach
    // the primary-agent rule.
    await grantConfigure(b, w.adminB, w.ob, w.pB, "owner");
    await grantConfigure(b, w.adminB, w.ob, w.qB, "operator");
    const granted = await request(b.origin).patch(`/api/agents/${w.sbQ}/permission-grants`).set(asPerson(w.adminB))
      .send({ permissionKey: "agents:configure", enabled: true });
    expect(granted.status, JSON.stringify(granted.body)).toBe(200);
    w.pLinkA = await makeLink(a, w.adminA, w.oa, w.pA, { server: b.origin, companyId: w.ob, userId: w.pB, companyName: "Bluebird" });
    w.pLinkB = await makeLink(b, w.adminB, w.ob, w.pB, { server: a.origin, companyId: w.oa, userId: w.pA, companyName: "Acorn" });
    w.qLinkA = await makeLink(a, w.adminA, w.oa, w.qA, { server: b.origin, companyId: w.ob, userId: w.qB, companyName: "Bluebird" });
    w.qLinkB = await makeLink(b, w.adminB, w.ob, w.qB, { server: a.origin, companyId: w.oa, userId: w.qA, companyName: "Acorn" });
    // Pat's link between two companies on server A: the same exchange, in process.
    w.oa2 = await company(a, "Aspen");
    await member(a, w.oa2, w.pA);
    await member(a, w.oa2, w.adminA, "owner");
    await grantConfigure(a, w.adminA, w.oa2, w.pA, "owner");
    w.sa2P = await agent(a, w.oa2, "Pat's primary agent in Aspen", w.pA, true);
    w.localLinkA = await makeLink(a, w.adminA, w.oa, w.pA, { server: a.origin, companyId: w.oa2, userId: w.pA, companyName: "Aspen" });
    w.localLinkA2 = await makeLink(a, w.adminA, w.oa2, w.pA, { server: a.origin, companyId: w.oa, userId: w.pA, companyName: "Acorn" });
    for (const [s, admin, companyId, linkId] of [
      [a, w.adminA, w.oa, w.pLinkA], [b, w.adminB, w.ob, w.pLinkB], [a, w.adminA, w.oa, w.qLinkA], [b, w.adminB, w.ob, w.qLinkB],
      [a, w.adminA, w.oa, w.localLinkA], [a, w.adminA, w.oa2, w.localLinkA2],
    ] as const) {
      expect((await adminLink(s, admin, companyId, linkId)).state).toBe("open");
    }
  }, 300_000);

  afterAll(async () => {
    await a?.stop();
    await b?.stop();
    await proxy?.close();
    for (const [name, value] of Object.entries(previousEnv)) {
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    }
  }, 120_000);

  it("starts from two confirmed halves for each person, with the keys trusted at the make and the grants read back", async () => {
    const halves = [] as unknown[];
    for (const [s, admin, companyId, linkId] of [
      [a, w.adminA, w.oa, w.pLinkA], [b, w.adminB, w.ob, w.pLinkB], [a, w.adminA, w.oa, w.qLinkA], [b, w.adminB, w.ob, w.qLinkB],
    ] as const) {
      const half = await adminLink(s, admin, companyId, linkId) as any;
      halves.push([half.state, half.pairConfirmed, [...new Set((half.trustedKeys ?? []).map((key: any) => key.via))]]);
    }
    const grants = await b.db.execute(sql`select principal_type, principal_id from principal_permission_grants
      where company_id = ${w.ob} and permission_key = 'agents:configure'`) as unknown as Array<{ principal_type: string; principal_id: string }>;
    const holders = new Set(grants.map((row) => `${row.principal_type}:${row.principal_id}`));
    expect({
      halves,
      patGrant: holders.has(`user:${w.pB}`), quinnGrant: holders.has(`user:${w.qB}`), sbqGrant: holders.has(`agent:${w.sbQ}`),
      // The person's own ceiling is enforced on both test servers (no shadow mode set).
      ceilingMode: process.env.PAPERCLIP_RESPONSIBLE_USER_AUTHZ_MODE ?? process.env.PAPERCLIP_RESPONSIBLE_USER_AUTHZ_SHADOW ?? "enforce",
    }).toEqual({
      // The first half made (Pat's on A) could read no key of the other company at its make, which had signed nothing
      // yet: it recorded the key of the first statement it verified (the first pairing). Every later half read them at its make.
      halves: [["open", true, ["first_pairing"]], ["open", true, ["make"]], ["open", true, ["make"]], ["open", true, ["make"]]],
      patGrant: true, quinnGrant: true, sbqGrant: true, ceilingMode: "enforce",
    });
  }, 60_000);

  it("refuses both operations on another person's agent and an unowned agent before dispatch on B", async () => {
    const quinn = await personMessageRun(a, w.oa, w.saQ, w.qA);
    for (const target of [w.sbP, w.unowned]) {
      const before = await configuration(b, w.adminB, target);
      for (const operation of ["agent.model.update", "agent.model.read"]) {
        const refused = await act(a, quinn, w.qLinkA, {
          operation, idempotencyKey: `other-${operation}-${target}`,
          arguments: operation === "agent.model.read" ? { agentId: target }
            : { agentId: target, model: M2, expectedConfigurationRevision: before.configurationRevision },
        });
        const refusal = { code: "act_target_not_mapped", reason: null };
        expect(refused.status).toBe(201);
        expect(refused.body).toMatchObject({ state: "settled", status: 403, result: null, refusal });
        const receipt = (await inboundActs(w.qLinkB)).find((row) => row.actId === refused.body.actId);
        expect(receipt).toMatchObject({ state: "settled", httpStatus: 403, agentId: w.sbQ, targetAgentId: target,
          projection: { refusal } });
        const record = (await audit(b, w.adminB, w.ob, w.qLinkB)).events.find((event) => event.actId === refused.body.actId);
        expect(record).toMatchObject({ event: "act_received", direction: "inbound", result: "refused", httpStatus: 403,
          reason: refusal.code, operation, primaryAgentId: w.sbQ });
        expect(await activityOf(refused.body.actId)).toEqual([]);
      }
      expect(await configuration(b, w.adminB, target)).toEqual(before);
      expect(before.adapterConfig.model).toBe(M1);
    }
    const own = await configuration(b, w.adminB, w.sbQ);
    const stale = await act(a, quinn, w.qLinkA, { operation: "agent.model.update", idempotencyKey: "stale-own",
      arguments: { agentId: w.sbQ, model: M2, expectedConfigurationRevision: "0".repeat(64) } });
    expect(stale.body).toMatchObject({ state: "settled", status: 409, result: null });
    expect(await configuration(b, w.adminB, w.sbQ)).toEqual(own);
  }, 120_000);

  it("refuses Quinn's own agent on server B the same change in its own run, on both builds", async () => {
    const issueId = randomUUID();
    counter += 1;
    await b.db.insert(issues).values({ id: issueId, companyId: w.ob, issueNumber: 7000 + counter, identifier: `BQ-${counter}`, title: "Change a model",
      status: "in_progress", workMode: "standard", assigneeAgentId: w.sbQ, responsibleUserId: w.qB });
    const run = await startRun(b, { companyId: w.ob, agentId: w.sbQ, issueId, responsibleUserId: w.qB, keyUserId: w.qB, receiptId: null });
    const current = await configuration(b, w.adminB, w.sbP);
    const res = await request(b.origin).patch(`/api/agents/${w.sbP}`).set(run.headers)
      .send({ adapterConfig: { model: M2 }, expectedConfigurationRevision: current.configurationRevision });
    expect(res.status).toBe(403);
    expect(res.body).toMatchObject({ code: "RESPONSIBLE_USER_UNAUTHORIZED", details: { reason: "deny_primary_agent_owner" } });
  }, 60_000);

  it("reads Pat's agent on server B from Pat's own chat, and changes its model, recorded on both servers", async () => {
    await quietLink(6);
    // SB-P has a task session and runtime session state that a model change ends, and one earlier run on M1.
    const earlier = randomUUID();
    await b.db.insert(heartbeatRuns).values({ id: earlier, companyId: w.ob, agentId: w.sbP, status: "succeeded", invocationSource: "on_demand",
      startedAt: new Date(Date.now() - 120_000), finishedAt: new Date(Date.now() - 60_000), usageJson: { model: M1 } });
    await b.db.insert(agentTaskSessions).values({ companyId: w.ob, agentId: w.sbP, adapterType: "paperclip_runner", taskKey: "earlier-task",
      sessionParamsJson: { sessionId: "made-up-session" }, lastRunId: earlier });
    await b.db.insert(agentRuntimeState).values({ agentId: w.sbP, companyId: w.ob, adapterType: "paperclip_runner", sessionId: "made-up-session",
      stateJson: { turn: 1 } }).onConflictDoNothing();
    const pat = await personMessageRun(a, w.oa, w.saP, w.pA);
    const listed = await list(a, pat);
    expect(listed.status).toBe(200);
    expect(listed.body.links).toEqual([
      { linkId: w.pLinkA, peerCompanyLabel: "Bluebird", state: "open", threadIssueId: null },
      { linkId: w.localLinkA, peerCompanyLabel: "Aspen", state: "open", threadIssueId: null },
    ]);

    const read = await act(a, pat, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "p-read-1" });
    expect(read.status, JSON.stringify(read.body)).toBe(201);
    expect(read.body, JSON.stringify(read.body)).toMatchObject({ state: "settled", status: 200, replayed: false,
      result: { agentId: w.sbP, model: M1, status: "idle" } });
    const revision = read.body.result.configurationRevision as string;
    expect(revision).toMatch(/^[0-9a-f]{64}$/);

    const changed = await act(a, pat, w.pLinkA, { operation: "agent.model.update", idempotencyKey: "p-change-1",
      arguments: { model: M2, expectedConfigurationRevision: revision } });
    expect(changed.status, JSON.stringify(changed.body)).toBe(201);
    expect(changed.body).toMatchObject({ state: "settled", status: 200, replayed: false,
      result: { agentId: w.sbP, previousModel: M1, model: M2, unchanged: { provider: true, harness: true, binding: true } } });
    expect(changed.body.result.configurationRevision).not.toBe(revision);

    // Read back three ways: a fresh read over the link, B's own record and revision, and both audits.
    const again = await act(a, pat, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "p-read-2" });
    expect(again.body.result).toMatchObject({ agentId: w.sbP, model: M2, configurationRevision: changed.body.result.configurationRevision });
    expect((await configuration(b, w.adminB, w.sbP)).adapterConfig.model).toBe(M2);
    const revisions = await request(b.origin).get(`/api/agents/${w.sbP}/config-revisions`).set(asPerson(w.adminB));
    expect(revisions.body[0]).toMatchObject({ createdByAgentId: w.sbP, createdByUserId: null });
    const sent = (await audit(a, w.adminA, w.oa, w.pLinkA));
    const received = (await audit(b, w.adminB, w.ob, w.pLinkB));
    const rowA = sent.events.find((event) => event.actId === changed.body.actId);
    const rowB = received.events.find((event) => event.actId === changed.body.actId);
    expect(rowA).toMatchObject({ event: "act_sent", direction: "outbound", result: "settled", httpStatus: 200, operation: "agent.model.update",
      attempt: "run", userId: w.pA, primaryAgentId: w.saP, runId: pat.runId, taskId: pat.issueId, originCommentId: pat.commentId });
    expect(rowB).toMatchObject({ event: "act_received", direction: "inbound", result: "settled", httpStatus: 200, operation: "agent.model.update",
      attempt: "run", userId: w.pB, primaryAgentId: w.sbP, originLabel: patOrigin() });
    // The sending server gives no name of its own, and B shows none.
    expect(rowB).not.toHaveProperty("peerClaimedName");
    expect(rowA!.requestSha256).toBe(rowB!.requestSha256);
    expect(rowA!.localGeneration).toBe(rowB!.peerGeneration);
    // No body, model, statement or key in either audit.
    for (const text of [sent.text, received.text]) expect(text).not.toMatch(new RegExp(`${M2}|${M1}|eyJ|"kid"`));
    // B's own activity rows for the call name where it came from, from B's own half.
    const activity = await activityOf(changed.body.actId);
    expect(activity.map((row) => [row.action, row.actorType, row.actorId, (row.details as any).viaPrimaryAgentLink.origin]))
      .toEqual([["agent.updated", "agent", w.sbP, patOrigin()]]);
    // The model change ended SB-P's task sessions and runtime session state, as a change by hand does.
    expect(await b.db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, w.sbP))).toEqual([]);
    const [runtime] = await b.db.select().from(agentRuntimeState).where(eq(agentRuntimeState.agentId, w.sbP));
    expect(runtime?.sessionId ?? null).toBeNull();
    // The saved model is M2; the last run, from before the change, is still recorded as it ran, on M1.
    const [earlierRun] = await b.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, earlier));
    expect(earlierRun!.usageJson).toEqual({ model: M1 });
    // The answer went only into the calling run's record: nothing of it is in Pat's chat or any comment here.
    const comments = await a.db.select().from(issueComments).where(eq(issueComments.companyId, w.oa));
    expect(JSON.stringify(comments)).not.toContain(M2);
  }, 180_000);

  it("runs a repeated act once, settles a lost answer from B's receipt, and refuses another request under the same key", async () => {
    await quietLink(9);
    const pat = await personMessageRun(a, w.oa, w.saP, w.pA);
    const read = await act(a, pat, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "p-read-3" });
    const first = await act(a, pat, w.pLinkA, { operation: "agent.model.update", idempotencyKey: "p-change-2",
      arguments: { model: M3, expectedConfigurationRevision: read.body.result.configurationRevision } });
    expect(first.body).toMatchObject({ state: "settled", status: 200, replayed: false });
    const repeat = await act(a, pat, w.pLinkA, { operation: "agent.model.update", idempotencyKey: "p-change-2",
      arguments: { model: M3, expectedConfigurationRevision: read.body.result.configurationRevision } });
    expect(repeat.status).toBe(200);
    expect(repeat.body).toEqual({ ...first.body, replayed: true });
    expect((await activityOf(first.body.actId)).filter((row) => row.action === "agent.updated")).toHaveLength(1);

    // A lost answer: B runs the act, the reply is cut on the way back.
    const read2 = await act(a, pat, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "p-read-4" });
    proxy.dropNextActAnswer();
    const lost = await act(a, pat, w.pLinkA, { operation: "agent.model.update", idempotencyKey: "p-change-3",
      arguments: { model: M2, expectedConfigurationRevision: read2.body.result.configurationRevision } });
    expect(proxy.dropped()).toBe(1);
    expect(lost.status, JSON.stringify(lost.body)).toBe(201);
    expect(lost.body).toMatchObject({ state: "outcome_unknown", status: null, result: null });
    const [onB] = (await inboundActs(w.pLinkB)).filter((row) => row.actId === lost.body.actId);
    expect(onB).toMatchObject({ state: "settled", httpStatus: 200 });
    const settled = await act(a, pat, w.pLinkA, { operation: "agent.model.update", idempotencyKey: "p-change-3",
      arguments: { model: M2, expectedConfigurationRevision: read2.body.result.configurationRevision } });
    expect(settled.body).toMatchObject({ actId: lost.body.actId, state: "settled", status: 200, result: { previousModel: M3, model: M2 } });
    expect((await activityOf(lost.body.actId)).filter((row) => row.action === "agent.updated")).toHaveLength(1);
    // The same key with another request.
    const conflict = await act(a, pat, w.pLinkA, { operation: "agent.model.update", idempotencyKey: "p-change-3",
      arguments: { model: M1, expectedConfigurationRevision: read2.body.result.configurationRevision } });
    expect(conflict.status).toBe(409);
    expect(conflict.body.code).toBe("idempotency_conflict");
  }, 180_000);

  it("refuses an act on Pat's link from Quinn's run, before anything reaches B", async () => {
    const quinn = await personMessageRun(a, w.oa, w.saQ, w.qA);
    const countBefore = (await inboundActs(w.pLinkB)).length;
    const res = await act(a, quinn, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "q-on-p" });
    expect(res.status).toBe(403);
    expect(res.body.code).toBe("not_link_person");
    expect((await inboundActs(w.pLinkB)).length).toBe(countBefore);
  }, 60_000);

  it("acts only from a run the person's own chat message started; each other start is refused with its own code", async () => {
    await quietLink(3);
    const cy = await personMessageRun(a, w.oa, w.saCy, w.cyA);
    expect((await list(a, cy)).body).toEqual({ links: [] });
    const countBefore = (await inboundActs(w.pLinkB)).length;
    const read = (run: Run, key: string) => act(a, run, w.pLinkA, { operation: "agent.model.read", idempotencyKey: key });
    const outcomes: Record<string, unknown> = {};

    // A worker in a run for Pat.
    const workerTask = randomUUID();
    counter += 1;
    await a.db.insert(issues).values({ id: workerTask, companyId: w.oa, issueNumber: 8000 + counter, identifier: `W-${counter}`, title: "Work",
      status: "in_progress", workMode: "standard", assigneeAgentId: w.worker, responsibleUserId: w.pA });
    const worker = await startRun(a, { companyId: w.oa, agentId: w.worker, issueId: workerTask, responsibleUserId: w.pA, keyUserId: w.pA, receiptId: null });
    outcomes.worker = (await read(worker, "w-1")).body.code;

    // Pat's agent on a task Quinn filed.
    const quinnsTask = randomUUID();
    counter += 1;
    await a.db.insert(issues).values({ id: quinnsTask, companyId: w.oa, issueNumber: 8000 + counter, identifier: `Q-${counter}`, title: "Quinn asks",
      status: "in_progress", workMode: "standard", assigneeAgentId: w.saP, createdByUserId: w.qA, responsibleUserId: w.qA });
    const forQuinn = await startRun(a, { companyId: w.oa, agentId: w.saP, issueId: quinnsTask, responsibleUserId: w.qA, keyUserId: w.qA, receiptId: null });
    outcomes.taskQuinnFiled = (await read(forQuinn, "qf-1")).body.code;

    // Pat's chat, woken by Quinn's agent's comment.
    const chat = await chatOf(a, w.oa, w.saP, w.pA);
    const [peerComment] = await a.db.insert(issueComments).values({ companyId: w.oa, issueId: chat, body: "From Quinn's agent",
      authorType: "agent", authorAgentId: w.saQ }).returning();
    const peerReceipt = await chatReceipt(a, { companyId: w.oa, agentId: w.saP, issueId: chat, commentId: peerComment!.id, byType: "agent", byId: w.saQ });
    const peerWoken = await startRun(a, { companyId: w.oa, agentId: w.saP, issueId: chat, responsibleUserId: w.pA, keyUserId: w.pA, receiptId: peerReceipt,
      context: { wakeCommentIds: [peerComment!.id] } });
    outcomes.peerComment = (await read(peerWoken, "pc-1")).body.code;

    // A monitor wake, a continuation wake and a retry with no recorded origin, on Pat's chat.
    const monitorReceipt = await chatReceipt(a, { companyId: w.oa, agentId: w.saP, issueId: chat, commentId: randomUUID(), byType: "system", byId: null,
      reason: "issue_monitor_due", source: "automation", key: `monitor:${randomUUID()}` });
    outcomes.monitor = (await read(await startRun(a, { companyId: w.oa, agentId: w.saP, issueId: chat, responsibleUserId: w.pA, keyUserId: w.pA,
      receiptId: monitorReceipt }), "m-1")).body.code;
    const continuationReceipt = await chatReceipt(a, { companyId: w.oa, agentId: w.saP, issueId: chat, commentId: randomUUID(), byType: "system", byId: null,
      reason: "conversation_continuation", source: "automation", key: `continuation:${randomUUID()}` });
    outcomes.continuation = (await read(await startRun(a, { companyId: w.oa, agentId: w.saP, issueId: chat, responsibleUserId: w.pA, keyUserId: w.pA,
      receiptId: continuationReceipt }), "c-1")).body.code;
    outcomes.retry = (await read(await startRun(a, { companyId: w.oa, agentId: w.saP, issueId: chat, responsibleUserId: w.pA, keyUserId: w.pA,
      receiptId: null, context: { retryOfRunId: randomUUID() } }), "r-1")).body.code;

    // A run Pat's message started, into which Quinn's agent's comment was also delivered.
    const mixed = await personMessageRun(a, w.oa, w.saP, w.pA);
    const [late] = await a.db.insert(issueComments).values({ companyId: w.oa, issueId: mixed.issueId, body: "Also from Quinn's agent",
      authorType: "agent", authorAgentId: w.saQ }).returning();
    await a.db.update(heartbeatRuns).set({ contextSnapshot: { issueId: mixed.issueId, wakeCommentIds: [mixed.commentId, late!.id] } })
      .where(eq(heartbeatRuns.id, mixed.runId));
    outcomes.mixedInputs = (await read(mixed, "mx-1")).body.code;

    expect(outcomes).toEqual({
      worker: "not_a_primary_agent", taskQuinnFiled: "responsible_person_mismatch", peerComment: "origin_not_person",
      monitor: "origin_not_person", continuation: "origin_not_person", retry: "origin_unproven", mixedInputs: "origin_mixed",
    });
    expect((await inboundActs(w.pLinkB)).length).toBe(countBefore);
    // The control: Pat's fresh message starts a run that acts.
    const fresh = await personMessageRun(a, w.oa, w.saP, w.pA);
    expect((await read(fresh, "fresh-1")).body).toMatchObject({ state: "settled", status: 200, result: { agentId: w.sbP } });
    expect((await list(a, cy)).body).toEqual({ links: [] });
  }, 180_000);

  it("stops at every stop, tells A's own refusal from B's, and lets only a model change through while SB-P is paused", async () => {
    await quietLink(12);
    let n = 0;
    const readNow = async () => act(a, await personMessageRun(a, w.oa, w.saP, w.pA), w.pLinkA, { operation: "agent.model.read", idempotencyKey: `stop-${n += 1}` });
    // Where the refusal came from: A's own (a code on A's answer, nothing reaches B) or B's at the exchange (a settled refusal).
    const where = (res: { body: any }) => res.body.code ? ["A", res.body.code] : ["B", res.body.state, res.body.refusal?.code];
    const reconfirm = async () => {
      await request(a.origin).post(`/api/companies/${w.oa}/primary-agent-links/${w.pLinkA}/reissue`).set(asPerson(w.adminA)).send({});
      expect((await adminLink(a, w.adminA, w.oa, w.pLinkA)).state).toBe("open");
    };
    const seen: Record<string, unknown> = {};
    // Pat's own Stop on A: A refuses at once, nothing reaches B.
    const countBefore = (await inboundActs(w.pLinkB)).length;
    expect((await request(a.origin).post(`/api/companies/${w.oa}/primary-agent-links/me/${w.pLinkA}/stop`).set(asPerson(w.pA)).send({})).status).toBe(200);
    seen.patStopA = where(await readNow());
    expect((await inboundActs(w.pLinkB)).length).toBe(countBefore);
    expect((await request(a.origin).post(`/api/companies/${w.oa}/primary-agent-links/me/${w.pLinkA}/restart`).set(asPerson(w.pA)).send({})).status).toBe(200);
    await reconfirm();
    // Pat's own Stop on B: B refuses the exchange call.
    expect((await request(b.origin).post(`/api/companies/${w.ob}/primary-agent-links/me/${w.pLinkB}/stop`).set(asPerson(w.pB)).send({})).status).toBe(200);
    // B tells A of the stop once, so A refuses at once and nothing reaches B.
    const bRowsBefore = (await inboundActs(w.pLinkB)).length;
    seen.patStopB = where(await readNow());
    expect((await inboundActs(w.pLinkB)).length).toBe(bRowsBefore);
    expect((await request(b.origin).post(`/api/companies/${w.ob}/primary-agent-links/me/${w.pLinkB}/restart`).set(asPerson(w.pB)).send({})).status).toBe(200);
    await reconfirm();
    // Bluebird's own setting off.
    expect((await request(b.app).put(`/api/companies/${w.ob}/primary-agents-cross-company`).set(asPerson(w.pB)).send({ enabled: false })).status).toBe(200);
    // With contact off B sends nothing: A learns only from B's refusal at the exchange.
    seen.settingOff = where(await readNow());
    expect((await request(b.app).put(`/api/companies/${w.ob}/primary-agents-cross-company`).set(asPerson(w.pB)).send({ enabled: true })).status).toBe(200);
    await reconfirm();
    // B's kill switch.
    expect((await request(b.origin).patch("/api/instance/settings/general").set(asPerson(w.adminB)).send({ primaryAgentLinksStopped: true })).status).toBe(200);
    seen.killSwitch = where(await readNow());
    expect((await request(b.origin).patch("/api/instance/settings/general").set(asPerson(w.adminB)).send({ primaryAgentLinksStopped: false })).status).toBe(200);
    await reconfirm();
    // An admin's stop of B's half.
    expect((await request(b.origin).post(`/api/companies/${w.ob}/primary-agent-links/${w.pLinkB}/admin-stop`).set(asPerson(w.adminB)).send({})).status).toBe(200);
    seen.adminStop = where(await readNow());
    expect((await request(b.origin).post(`/api/companies/${w.ob}/primary-agent-links/${w.pLinkB}/admin-restart`).set(asPerson(w.adminB)).send({})).status).toBe(200);
    await reconfirm();
    expect(seen).toEqual({
      patStopA: ["A", "link_stopped"],
      patStopB: ["A", "link_stopped"],
      settingOff: ["B", "settled", "paused"],
      killSwitch: ["B", "settled", "paused"],
      adminStop: ["A", "link_stopped"],
    });
    expect((await readNow()).body).toMatchObject({ state: "settled", status: 200 });

    // SB-P paused: a model change runs and wakes, resumes and re-budgets nothing; a read is refused as paused.
    // An instance admin on B pauses it, signed in (Pat's grants here are only the one this proof needs).
    const paused = await request(b.origin).post(`/api/agents/${w.sbP}/pause`).set(asPerson(w.adminB)).send({});
    expect(paused.status, JSON.stringify(paused.body)).toBe(200);
    const pausedBefore = await b.db.select().from(agents).where(eq(agents.id, w.sbP));
    const wakesBefore = (await b.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, w.sbP))).length;
    const pat = await personMessageRun(a, w.oa, w.saP, w.pA);
    const readPaused = await act(a, pat, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "paused-read" });
    const other = await configuration(b, w.adminB, w.unowned);
    const otherPaused = await act(a, pat, w.pLinkA, { operation: "agent.model.update", idempotencyKey: "paused-other",
      arguments: { agentId: w.unowned, model: M3, expectedConfigurationRevision: other.configurationRevision } });
    const current = await configuration(b, w.adminB, w.sbP);
    const changePaused = await act(a, pat, w.pLinkA, { operation: "agent.model.update", idempotencyKey: "paused-change",
      arguments: { model: M1, expectedConfigurationRevision: current.configurationRevision } });
    expect([readPaused.body.refusal?.code, otherPaused.body.refusal?.code]).toEqual(["receiver_agent_paused", "act_target_not_mapped"]);
    expect(changePaused.body).toMatchObject({ state: "settled", status: 200, result: { model: M1 } });
    const [pausedAfter] = await b.db.select().from(agents).where(eq(agents.id, w.sbP));
    expect({ status: pausedAfter!.status, budget: pausedAfter!.budgetMonthlyCents })
      .toEqual({ status: "paused", budget: pausedBefore[0]!.budgetMonthlyCents });
    expect((await b.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, w.sbP))).length).toBe(wakesBefore);
    expect((await request(b.origin).post(`/api/agents/${w.sbP}/resume`).set(asPerson(w.adminB)).send({})).status).toBe(200);
  }, 300_000);

  it("lets a steer the person sent into the run their message started count as theirs", async () => {
    const quinn = await personMessageRun(a, w.oa, w.saQ, w.qA);
    // Quinn writes again while the run is running, steering the message into that run.
    const steer = await request(a.origin).post(`/api/issues/${quinn.issueId}/comments`).set(asPerson(w.qA))
      .send({ body: "And read its model first.", clientRequestId: randomUUID(), chatDelivery: { mode: "steer", runId: quinn.runId } });
    expect(steer.status, JSON.stringify(steer.body)).toBe(201);
    // The server keeps the steered message's own request, asked for by Quinn.
    const [joined] = await a.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, w.saQ),
      eq(agentWakeupRequests.idempotencyKey, `conversation-comment:${steer.body.id}`)));
    const res = await act(a, quinn, w.qLinkA, { operation: "agent.model.read", idempotencyKey: "steered-read" });
    expect({ joined: [joined?.requestedByActorType, joined?.requestedByActorId === w.qA], state: res.body.state, status: res.body.status,
      agent: res.body.result?.agentId === w.sbQ })
      .toEqual({ joined: ["user", true], state: "settled", status: 200, agent: true });
  }, 60_000);

  it("answers the same on both paths: two servers over HTTP, and two companies on one server in process", async () => {
    await quietLink(7);
    type Path = { name: string; link: string; target: string; receiving: TestServer; receivingHalf: string };
    const paths: Path[] = [
      { name: "http", link: w.pLinkA, target: w.sbP, receiving: b, receivingHalf: w.pLinkB },
      { name: "in_process", link: w.localLinkA, target: w.sa2P, receiving: a, receivingHalf: w.localLinkA2 },
    ];
    const outcomes: Record<string, unknown> = {};
    for (const path of paths) {
      const pat = await personMessageRun(a, w.oa, w.saP, w.pA);
      const key = (name: string) => `both-${path.name}-${name}`;
      const read = await act(a, pat, path.link, { operation: "agent.model.read", idempotencyKey: key("read") });
      // A refusal by the receiving route itself: a configuration revision that is no longer the saved one.
      const stale = await act(a, pat, path.link, { operation: "agent.model.update", idempotencyKey: key("stale"),
        arguments: { model: M3, expectedConfigurationRevision: "0".repeat(64) } });
      // A receiving handler that runs out of time: the receiving half is held for longer than the exchange waits.
      let release!: () => void;
      const released = new Promise<void>((resolve) => { release = resolve; });
      let held!: () => void;
      const holding = new Promise<void>((resolve) => { held = resolve; });
      const holder = path.receiving.db.transaction(async (tx) => {
        await tx.select({ id: primaryAgentLinks.id }).from(primaryAgentLinks).where(eq(primaryAgentLinks.id, path.receivingHalf)).for("update");
        held();
        await released;
      });
      await holding;
      const started = Date.now();
      const slow = await act(a, pat, path.link, { operation: "agent.model.read", idempotencyKey: key("slow") });
      const waited = Date.now() - started;
      release();
      await holder;
      // Once the half is free the receiving side runs and settles it; the sender learns it from a status query.
      await vi.waitFor(async () => {
        const [row] = await path.receiving.db.select().from(primaryAgentLinkActs).where(and(
          eq(primaryAgentLinkActs.actId, slow.body.actId), eq(primaryAgentLinkActs.direction, "inbound")));
        expect(row?.state).toBe("settled");
      }, { timeout: 30_000, interval: 250 });
      const settled = await act(a, pat, path.link, { operation: "agent.model.read", idempotencyKey: key("slow") });
      outcomes[path.name] = {
        read: [read.status, read.body.state, read.body.status, Object.keys(read.body.result ?? {}).sort(), read.body.result?.agentId === path.target],
        routeRefusal: [stale.status, stale.body.state, stale.body.status, stale.body.result],
        outOfTime: [slow.status, slow.body.state, slow.body.status, waited >= 14_000 && waited < 30_000],
        afterStatusQuery: [settled.status, settled.body.state, settled.body.status, settled.body.actId === slow.body.actId],
      };
    }
    expect(outcomes.in_process).toEqual(outcomes.http);
    expect(outcomes.http).toEqual({
      read: [201, "settled", 200, ["agentId", "configurationRevision", "model", "status", "updatedAt"], true],
      routeRefusal: [201, "settled", 409, null],
      outOfTime: [201, "outcome_unknown", null, true],
      afterStatusQuery: [200, "settled", 200, true],
    });
  }, 180_000);

  it("refuses oversized model projections before changing the saved model, over HTTP and in process", async () => {
    // Exercise both links before the emergency rotation retires the in-process link's trust.
    const outcomes = [];
    for (const [receiving, admin, link, half, target] of [
      [b, w.adminB, w.pLinkA, w.pLinkB, w.sbP],
      [a, w.adminA, w.localLinkA, w.localLinkA2, w.sa2P],
    ] as const) {
      await quietLink(2, receiving, half);
      const original = await configuration(receiving, admin, target);
      const saved = "large-model-" + "x".repeat(16_384);
      const set = await request(receiving.origin).patch(`/api/agents/${target}`).set(asPerson(admin))
        .send({ adapterConfig: { model: saved } });
      expect(set.status).toBe(200);
      const local = await configuration(receiving, admin, target);
      expect(local.adapterConfig.model).toBe(saved);
      const pat = await personMessageRun(a, w.oa, w.saP, w.pA);
      const read = await act(a, pat, link, { operation: "agent.model.read", idempotencyKey: "large-read" });
      const change = await act(a, pat, link, { operation: "agent.model.update", idempotencyKey: "large-change",
        arguments: { model: M1, expectedConfigurationRevision: local.configurationRevision } });
      for (const answer of [read, change]) {
        const rows = (await receiptsOf(receiving, answer.body.actId)).filter((row) => row.direction === "inbound");
        outcomes.push([answer.body.state, answer.body.status, answer.body.refusal?.code, answer.body.result,
          rows.length, Buffer.byteLength(JSON.stringify(rows[0]?.projection ?? null))]);
      }
      outcomes.push((await configuration(receiving, admin, target)).adapterConfig.model === saved);
      const restored = await request(receiving.origin).patch(`/api/agents/${target}`).set(asPerson(admin))
        .send({ adapterConfig: { model: original.adapterConfig.model } });
      expect(restored.status).toBe(200);
    }
    const size = Buffer.byteLength(JSON.stringify({ refusal: { code: "act_projection_too_large", reason: null } }));
    const refusal = ["settled", 422, "act_projection_too_large", null, 1, size];
    expect(outcomes).toEqual([refusal, refusal, true, refusal, refusal, true]);
  }, 180_000);

  it("omits a result that fits the exchange but not the complete agent receipt", async () => {
    await quietLink(1, a, w.localLinkA2);
    const original = await configuration(a, w.adminA, w.sa2P);
    // This model is 15,972 bytes in UTF-8. Counting characters would miss the overflow.
    const model = "large-model-" + "é".repeat(7_980);
    const save = (value: string | undefined) => request(a.origin).patch(`/api/agents/${w.sa2P}`).set(asPerson(w.adminA))
      .send({ adapterConfig: { model: value } });
    expect((await save(model)).status).toBe(200);
    try {
      const run = await personMessageRun(a, w.oa, w.saP, w.pA);
      const input = { operation: "agent.model.read", idempotencyKey: "agent-reply-size" };
      const first = await act(a, run, w.localLinkA, input);
      expect(first.status).toBe(201);
      const { actId } = first.body;
      const rows = await receiptsOf(a, actId);
      const received = rows.find((row) => row.direction === "inbound");
      const sent = rows.find((row) => row.direction === "outbound");
      expect(received?.projection).toMatchObject({ result: { model } });
      expect(sent?.answerBytes).toBeLessThanOrEqual(16_384);
      const get = await readAct(run, w.localLinkA, actId);
      const repeat = await act(a, run, w.localLinkA, input);
      expect([get.status, repeat.status]).toEqual([200, 200]);
      for (const answer of [first, get, repeat]) {
        expect(Buffer.byteLength(answer.text)).toBeLessThanOrEqual(16_384);
        expect(answer.body).toMatchObject({ actId, state: "settled", status: 200, result: null, refusal: null,
          projectionOmitted: true, replayed: answer !== first });
      }
      expect(sent?.projection).toEqual({ result: null, projectionOmitted: true });
      expect(await auditRowsOf(a, actId)).toEqual([["act_received", "settled", 200], ["act_sent", "settled", 200]]);
    } finally {
      expect((await save(original.adapterConfig.model)).status).toBe(200);
    }
  }, 180_000);

  it("leaves B's act outcome_unknown when B stopped between the change and the settlement, and never applies it twice", async () => {
    await quietLink(12);
    const pat = await personMessageRun(a, w.oa, w.saP, w.pA);
    const crashed = async (key: string, model: string) => {
      const read = await act(a, pat, w.pLinkA, { operation: "agent.model.read", idempotencyKey: `${key}-read` });
      expect(read.body.state, JSON.stringify(read.body)).toBe("settled");
      proxy.dropNextActAnswer();
      const sent = await act(a, pat, w.pLinkA, { operation: "agent.model.update", idempotencyKey: key,
        arguments: { model, expectedConfigurationRevision: read.body.result.configurationRevision } });
      expect(sent.body.state).toBe("outcome_unknown");
      // B's process stopped after the change committed and before the act settled: the state that leaves behind.
      const startedLongAgo = new Date(Date.now() - 2 * 60_000);
      await b.db.update(primaryAgentLinkActs).set({ state: "in_progress", httpStatus: null, projection: null, settledAt: null, lastAttemptAt: startedLongAgo })
        .where(and(eq(primaryAgentLinkActs.actId, sent.body.actId), eq(primaryAgentLinkActs.direction, "inbound")));
      return { sent, args: { model, expectedConfigurationRevision: read.body.result.configurationRevision } };
    };
    // At the next repeat: past the bound, B reads it as outcome_unknown and runs nothing.
    const first = await crashed("crash-1", M3);
    const repeat = await act(a, pat, w.pLinkA, { operation: "agent.model.update", idempotencyKey: "crash-1", arguments: first.args });
    const [onB] = await b.db.select().from(primaryAgentLinkActs).where(and(eq(primaryAgentLinkActs.actId, first.sent.body.actId),
      eq(primaryAgentLinkActs.direction, "inbound")));
    const recordB = (await audit(b, w.adminB, w.ob, w.pLinkB)).events.find((event) => event.actId === first.sent.body.actId);
    // At server start: a restarted process finds the second one past its bound and records it as outcome_unknown.
    const second = await crashed("crash-2", M1);
    const stopRestarted = await b.restart();
    try {
      await vi.waitFor(async () => {
        const [row] = await b.db.select().from(primaryAgentLinkActs).where(and(eq(primaryAgentLinkActs.actId, second.sent.body.actId),
          eq(primaryAgentLinkActs.direction, "inbound")));
        expect(row?.state).toBe("outcome_unknown");
      }, { timeout: 30_000, interval: 250 });
    } finally {
      await stopRestarted();
    }
    const repeatSecond = await act(a, pat, w.pLinkA, { operation: "agent.model.update", idempotencyKey: "crash-2", arguments: second.args });
    // The agent shows where it stands: each change applied once.
    const now = await act(a, pat, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "crash-read-after" });
    expect({
      repeat: [repeat.status, repeat.body.state, repeat.body.status],
      onB: onB!.state, recordB: recordB?.result,
      repeatSecond: [repeatSecond.body.state, repeatSecond.body.status],
      changes: [(await activityOf(first.sent.body.actId)).filter((row) => row.action === "agent.updated").length,
        (await activityOf(second.sent.body.actId)).filter((row) => row.action === "agent.updated").length],
      model: now.body.result.model,
    }).toEqual({
      repeat: [200, "outcome_unknown", null], onB: "outcome_unknown", recordB: "outcome_unknown",
      repeatSecond: ["outcome_unknown", null], changes: [1, 1], model: M1,
    });
  }, 180_000);

  // Exercise the in-process receiver before the emergency rotation below invalidates its trusted key.
  it("keeps a resume pointer on a receiver that refuses resets, and protects a goal without actions", async () => {
    await quietLink(2, a, w.localLinkA2);
    const pat = await personMessageRun(a, w.oa, w.saP, w.pA);
    const cfg = await configuration(a, w.adminA, w.sa2P);
    const [session] = await a.db.insert(agentTaskSessions).values({
      companyId: w.oa2, agentId: w.sa2P, adapterType: "paperclip_runner", taskKey: "resume",
      sessionParamsJson: { sessionId: "resume" },
    }).returning();
    const byId = eq(agentTaskSessions.id, session!.id);
    for (const code of ["act_session_present", "act_goal_history_present"]) {
      if (code === "act_goal_history_present") await a.db.update(agentTaskSessions).set({ goalStatus: "active" }).where(byId);
      const before = await a.db.select().from(agentTaskSessions).where(byId);
      const answer = await act(a, pat, w.localLinkA, { operation: "agent.model.update", idempotencyKey: code,
        arguments: { model: cfg.adapterConfig.model === M1 ? M2 : M1, expectedConfigurationRevision: cfg.configurationRevision } });
      expect(answer.body).toMatchObject({ status: 409, result: null, refusal: { code } });
      expect(await a.db.select().from(agentTaskSessions).where(byId)).toEqual(before);
      expect(await configuration(a, w.adminA, w.sa2P)).toEqual(cfg);
    }
  }, 180_000);

  it("keeps acts going across a planned rotation of A's link keys with no admin, and needs a re-issue after an emergency one", async () => {
    await quietLink(5);
    const trustedOnB = async () => (await b.db.select().from(primaryAgentLinks).where(eq(primaryAgentLinks.id, w.pLinkB)))[0]!.trustedKeys ?? [];
    const rotate = (step: string) => request(a.origin).post(`/api/companies/${w.oa}/primary-agent-links/key-rotation`).set(asPerson(w.adminA)).send({ step });
    const readNow = async (key: string) => act(a, await personMessageRun(a, w.oa, w.saP, w.pA), w.pLinkA, { operation: "agent.model.read", idempotencyKey: key });
    const before = (await trustedOnB()).map((key) => key.kid);
    // Begin: the next key is published, and A says hello on the link at once, naming it.
    const begun = await rotate("begin");
    expect(begun.status, JSON.stringify(begun.body)).toBe(200);
    const vouched = (await trustedOnB()).find((key) => key.kid === begun.body.keyId);
    // The next key may sign only after 24 hours: refused now. The test then dates the next key's publication a day back.
    const early = await rotate("complete");
    await a.db.execute(sql`update primary_agent_link_signing_keys set created_at = now() - interval '25 hours'
      where company_id = ${w.oa} and status = 'next'`);
    const completed = await rotate("complete");
    const afterPlanned = await readNow("rotation-planned");
    // An emergency rotation: no trusted key vouched for the new one. Acts wait for a re-issue on B; then they pass.
    const emergency = await rotate("emergency");
    // B's admin stops and restarts its half, which drops B's cached copy of A's key set at once.
    await request(b.origin).post(`/api/companies/${w.ob}/primary-agent-links/${w.pLinkB}/admin-stop`).set(asPerson(w.adminB)).send({});
    await request(b.origin).post(`/api/companies/${w.ob}/primary-agent-links/${w.pLinkB}/admin-restart`).set(asPerson(w.adminB)).send({});
    const refusedAct = await readNow("rotation-emergency");
    const halfB = await adminLink(b, w.adminB, w.ob, w.pLinkB) as any;
    const reissued = await request(b.origin).post(`/api/companies/${w.ob}/primary-agent-links/${w.pLinkB}/reissue`).set(asPerson(w.adminB)).send({});
    // A confirms again with B after the re-issue, then acts.
    await request(a.origin).post(`/api/companies/${w.oa}/primary-agent-links/${w.pLinkA}/reissue`).set(asPerson(w.adminA)).send({});
    const afterReissue = await readNow("rotation-reissued");
    expect({
      vouched: vouched ? [vouched.via, before.includes(vouched.vouchedBy ?? "")] : null,
      early: [early.status, early.body.code],
      completed: [completed.status, completed.body.keyId === begun.body.keyId],
      afterPlanned: [afterPlanned.body.state, afterPlanned.body.status],
      emergency: emergency.status,
      refused: [refusedAct.body.state, refusedAct.body.refusal?.code, halfB.actsNeedReissue],
      reissued: [reissued.status, [...new Set((await trustedOnB()).map((key) => key.via))]],
      afterReissue: [afterReissue.body.state, afterReissue.body.status],
    }).toEqual({
      vouched: ["succession", true],
      early: [409, "workload_identity_rotation_not_ready"],
      completed: [200, true],
      afterPlanned: ["settled", 200],
      emergency: 200,
      refused: ["settled", "acts_need_reissue", true],
      reissued: [200, ["reissue"]],
      afterReissue: ["settled", 200],
    });
  }, 180_000);

  it("does not answer a card or an approval on B in this cut: such an act is refused by the act list, and B's state is unchanged", async () => {
    await quietLink(2);
    const [approval] = await b.db.insert(approvals).values({ companyId: w.ob, type: "hire_agent", requestedByAgentId: w.sbP, status: "pending",
      payload: { name: "Made-up hire" } }).returning();
    const pat = await personMessageRun(a, w.oa, w.saP, w.pA);
    const countBefore = (await inboundActs(w.pLinkB)).length;
    const outcomes = [];
    for (const operation of ["approval.approve", "interaction.respond", "agent.key.create", "primary_agent_link.stop"]) {
      const res = await act(a, pat, w.pLinkA, { operation, arguments: { approvalId: approval!.id }, idempotencyKey: `not-listed-${operation}` });
      outcomes.push([operation, res.status, res.body.code]);
    }
    expect(outcomes).toEqual([
      ["approval.approve", 422, "operation_not_allowed"], ["interaction.respond", 422, "operation_not_allowed"],
      ["agent.key.create", 422, "operation_not_allowed"], ["primary_agent_link.stop", 422, "operation_not_allowed"],
    ]);
    const [after] = await b.db.select().from(approvals).where(eq(approvals.id, approval!.id));
    expect(after!.status).toBe("pending");
    expect((await inboundActs(w.pLinkB)).length).toBe(countBefore);
  }, 120_000);

  // ---- In this box only, where the test can sign: a made-up other server with keys of its own ----

  type Signer = { kid: string; privateKey: KeyObject; jwk: { x: string; y: string }; thumbprint: string };
  function newKey(): Signer {
    const { privateKey, publicKey } = generateKeyPairSync("ec", { namedCurve: "P-256" });
    const jwk = publicKey.export({ format: "jwk" }) as { x: string; y: string };
    const thumbprint = createHash("sha256").update(JSON.stringify({ crv: "P-256", kty: "EC", x: jwk.x, y: jwk.y })).digest("base64url");
    return { kid: `made-up-${randomUUID()}`, privateKey, jwk, thumbprint };
  }
  const requestHash = (operation: string, args: Record<string, unknown> = {}) =>
    createHash("sha256").update(`{"arguments":${JSON.stringify(args)},"operation":${JSON.stringify(operation)}}`).digest("hex");

  async function madeUpPeer() {
    let published: Signer[] = [newKey()];
    const companyId = randomUUID();
    const server = createServer((req, res) => {
      if (req.method === "GET" && req.url === `/oidc/companies/${companyId}/primary-agent-links/jwks.json`) {
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ keys: published.map((key) => ({ kty: "EC", crv: "P-256", x: key.jwk.x, y: key.jwk.y, kid: key.kid, alg: "ES256", use: "sig" })) }));
        return;
      }
      req.resume();
      req.on("end", () => {
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ ok: true, state: "open", generation: 0, kinds: ["act", "hello", "stop"] }));
      });
    });
    const port = await listen(server);
    const base = `http://127.0.0.1:${port}`;
    const part = (value: unknown) => Buffer.from(JSON.stringify(value)).toString("base64url");
    function statement(key: Signer, input: { toUser: string; fromUser: string; kind: string; body: string; vouchFor?: Signer[] }) {
      const now = Math.floor(Date.now() / 1000);
      const header = part({ alg: "ES256", typ: "paperclip-primary-agent-link+jwt", kid: key.kid });
      const claims = part({
        iss: `${base}/oidc/companies/${companyId}/primary-agent-links`, sub: `primary-agent-link-user:${input.fromUser}`,
        aud: `${b.origin}${EXCHANGE}`, to_company: w.ob, to_user: input.toUser, kind: input.kind,
        body_sha256: createHash("sha256").update(input.body).digest("hex"), iat: now, nbf: now, exp: now + 60, jti: randomUUID(),
        ...(input.vouchFor ? { link_keys: input.vouchFor.map((next) => ({ kid: next.kid, thumbprint: next.thumbprint })) } : {}),
      });
      const signature = sign("sha256", Buffer.from(`${header}.${claims}`), { key: key.privateKey, dsaEncoding: "ieee-p1363" }).toString("base64url");
      return `${header}.${claims}.${signature}`;
    }
    async function post(assertion: string, body: string) {
      const res = await fetch(`${b.origin}${EXCHANGE}`, { method: "POST",
        headers: { "content-type": "application/json", "Paperclip-Primary-Agent-Link-Assertion": assertion }, body });
      return { status: res.status, body: await res.json().catch(() => null) as any };
    }
    return {
      base, companyId,
      keys: () => published,
      publish: (keys: Signer[]) => { published = keys; },
      statement, post,
      close: async () => { server.closeAllConnections(); await new Promise<void>((resolve) => server.close(() => resolve())); },
    };
  }

  it("checks an act's statement in stages, and trusts a key for acts only at the make, a re-issue or by a trusted key's signature", async () => {
    const peer = await madeUpPeer();
    try {
      const rae = await person(b, "Rae");
      await member(b, w.ob, rae);
      await grantConfigure(b, w.adminB, w.ob, rae, "operator");
      const raeAgent = await agent(b, w.ob, "Rae's primary agent", rae, true);
      const remoteRae = `remote-${randomUUID()}`;
      const linkId = await makeLink(b, w.adminB, w.ob, rae, { server: peer.base, companyId: peer.companyId, userId: remoteRae, companyName: "Juniper" });
      const half = async () => (await b.db.select().from(primaryAgentLinks).where(eq(primaryAgentLinks.id, linkId)))[0]!;
      const k1 = peer.keys()[0]!;
      const results: Record<string, unknown> = {};
      // First pairing: the make recorded the key set at the half's address.
      results.firstPairing = (await half()).trustedKeys?.map((key) => [key.kid === k1.kid, key.via, key.thumbprint === k1.thumbprint]);
      const hello = () => JSON.stringify({ kind: "hello", generation: 0 });
      const sendHello = (key: Signer, vouchFor?: Signer[]) => { const body = hello(); return peer.post(peer.statement(key, { toUser: rae, fromUser: remoteRae, kind: "hello", body, vouchFor }), body); };
      expect((await sendHello(k1)).status).toBe(200);
      expect((await adminLink(b, w.adminB, w.ob, linkId)).state).toBe("open");
      const envelope = async (operation: string, extra: Record<string, unknown> = {}) => JSON.stringify({ kind: "act", generation: 0,
        peerGeneration: (await half()).stopGeneration, actId: randomUUID(), requestSha256: requestHash(operation), attempt: "run",
        operation, arguments: {}, ...extra });
      const sendAct = async (key: Signer, body: string) => peer.post(peer.statement(key, { toUser: rae, fromUser: remoteRae, kind: "act", body }), body);

      // A first act, signed with the trusted key: it runs, and B names where it came from from its own half.
      const body1 = await envelope("agent.model.read");
      const signed1 = peer.statement(k1, { toUser: rae, fromUser: remoteRae, kind: "act", body: body1 });
      const first = await peer.post(signed1, body1);
      results.trusted = [first.status, first.body?.result, first.body?.status, first.body?.projection?.agentId === raeAgent];
      // A status query for it runs nothing and answers its settlement; one for an act B never saw answers not_found.
      const actId1 = JSON.parse(body1).actId;
      const status = async (actId: string) => {
        const body = JSON.stringify({ kind: "act", generation: 0, peerGeneration: (await half()).stopGeneration, actId,
          requestSha256: requestHash("agent.model.read"), attempt: "status" });
        return (await sendAct(k1, body)).body?.result;
      };
      results.statusQueries = [await status(actId1), await status(randomUUID())];
      // The same statement again: refused as used. A body changed after signing: refused as not bound to it.
      results.usedTwice = [(await peer.post(signed1, body1)).status, (await peer.post(signed1, body1)).body?.code];
      const altered = body1.replace(`"actId":"${actId1}"`, `"actId":"${randomUUID()}"`);
      const changedBody = await peer.post(peer.statement(k1, { toUser: rae, fromUser: remoteRae, kind: "act", body: body1 }), altered);
      results.bodyChanged = [changedBody.status, changedBody.body?.code];
      // An envelope that claims another name for the sender: the envelope's rule for fields it does not list refuses
      // it, the name B shows stays built from its half, and the claimed name (with a marker in it) is stored nowhere.
      const marker = `claimed-name-marker-${randomUUID()}`;
      const named = await sendAct(k1, await envelope("agent.model.read", { senderName: `Someone else's agent ${marker}` }));
      results.named = [named.status, named.body?.code];
      // An operation that is not on the act list (answering an approval, in this cut): refused by the list, and recorded.
      const notListed = await sendAct(k1, await envelope("approval.approve"));
      results.notListed = [notListed.status, notListed.body?.status, notListed.body?.refusal?.code];
      // An operation off the list that carries the marker: refused by the list as before, and kept only as `unlisted`. The
      // same envelope again is answered from the receipt, and no receipt or audit row is added.
      const markedBody = await envelope(marker);
      const markedActId = JSON.parse(markedBody).actId as string;
      const marked = await sendAct(k1, markedBody);
      const kept = async () => {
        const receipts = await inboundActs(linkId);
        const events = (await audit(b, w.adminB, w.ob, linkId)).events;
        return {
          receipt: receipts.filter((row) => row.actId === markedActId).map((row) => row.operation),
          audit: events.filter((event) => event.actId === markedActId).map((event) => [event.event, event.operation]),
          counts: [receipts.length, events.length],
        };
      };
      const keptFirst = await kept();
      const markedAgain = await sendAct(k1, markedBody);
      const keptAgain = await kept();
      results.unlistedOperation = {
        first: [marked.status, marked.body?.result, marked.body?.status, marked.body?.refusal?.code, marked.body?.operation],
        stored: { receipt: keptFirst.receipt, audit: keptFirst.audit },
        again: [markedAgain.status, markedAgain.body?.result, markedAgain.body?.status, markedAgain.body?.refusal?.code,
          markedAgain.body?.operation, markedAgain.body?.replayed],
        nothingAdded: JSON.stringify(keptAgain) === JSON.stringify(keptFirst),
      };

      // A planned rotation, on a quiet link: the next key is published, the active key vouches for it by signature in a
      // hello, and acts continue on it after the switch with no admin.
      const k3 = newKey();
      peer.publish([k1, k3]);
      expect((await sendHello(k1, [k1, k3])).status).toBe(200);
      peer.publish([k3]);
      const rotated = await sendAct(k3, await envelope("agent.model.read"));
      results.plannedRotation = [rotated.status, rotated.body?.result];
      results.vouched = (await half()).trustedKeys?.find((key) => key.kid === k3.kid)?.vouchedBy === k1.kid;

      // An emergency rotation there: a key nobody trusted vouched for. A hello still verifies (by the address); an act
      // does not, the half's acts then wait for a re-issue, and the trusted key is refused too until then.
      const k2 = newKey();
      peer.publish([k2]);
      // An admin's stop and restart drop the cached key set, as after an emergency rotation.
      await request(b.origin).post(`/api/companies/${w.ob}/primary-agent-links/${linkId}/admin-stop`).set(asPerson(w.adminB)).send({});
      await request(b.origin).post(`/api/companies/${w.ob}/primary-agent-links/${linkId}/admin-restart`).set(asPerson(w.adminB)).send({});
      results.helloNewKey = (await sendHello(k2, [k2])).status;
      const untrusted = await sendAct(k2, await envelope("agent.model.read"));
      results.untrustedKey = [untrusted.status, untrusted.body?.code, (await adminLink(b, w.adminB, w.ob, linkId) as any).actsNeedReissue];
      peer.publish([k2, k3]);
      results.waitsForReissue = (await sendAct(k3, await envelope("agent.model.read"))).body?.code;

      // A re-issue records a new trust decision from the key set at the address; the old key is no longer trusted.
      peer.publish([k2]);
      expect((await request(b.origin).post(`/api/companies/${w.ob}/primary-agent-links/${linkId}/reissue`).set(asPerson(w.adminB)).send({})).status).toBe(200);
      results.reissuedTrust = (await half()).trustedKeys?.map((key) => [key.kid === k2.kid, key.via]);
      expect((await sendHello(k2)).status).toBe(200);
      const afterReissue = await sendAct(k2, await envelope("agent.model.read"));
      peer.publish([k2, k3]);
      const oldKey = await sendAct(k3, await envelope("agent.model.read"));
      results.afterReissue = [afterReissue.status, afterReissue.body?.result, oldKey.status, oldKey.body?.code];

      // Every table of B's database, every row read as text: the marker is in none of them.
      const tables = await b.db.execute(sql`select table_schema, table_name from information_schema.tables
        where table_type = 'BASE TABLE' and table_schema not in ('pg_catalog', 'information_schema')`) as unknown as
        Array<{ table_schema: string; table_name: string }>;
      expect(tables.length).toBeGreaterThan(100);
      const holding: string[] = [];
      for (const table of tables) {
        const rows = await b.db.execute(sql`select count(*)::int as n from ${sql.identifier(table.table_schema)}.${sql.identifier(table.table_name)} t
          where strpos(t::text, ${marker}) > 0`) as unknown as Array<{ n: number }>;
        if ((rows[0]?.n ?? 0) > 0) holding.push(`${table.table_schema}.${table.table_name}`);
      }
      results.markerHeldIn = holding;
      expect(results).toEqual({
        firstPairing: [[true, "make", true]],
        trusted: [200, "settled", 200, true],
        statusQueries: ["settled", "not_found"],
        usedTwice: [409, "statement_replayed"],
        bodyChanged: [401, "assertion_invalid"],
        named: [422, "envelope_invalid"],
        notListed: [200, 422, "operation_not_allowed"],
        unlistedOperation: {
          first: [200, "settled", 422, "operation_not_allowed", "unlisted"],
          stored: { receipt: ["unlisted"], audit: [["act_received", "unlisted"]] },
          again: [200, "settled", 422, "operation_not_allowed", "unlisted", true],
          nothingAdded: true,
        },
        plannedRotation: [200, "settled"],
        vouched: true,
        helloNewKey: 200,
        untrustedKey: [401, "acts_need_reissue", true],
        waitsForReissue: "acts_need_reissue",
        reissuedTrust: [[true, "reissue"]],
        afterReissue: [200, "settled", 401, "acts_need_reissue"],
        markerHeldIn: [],
      });
      const recorded = await audit(b, w.adminB, w.ob, linkId);
      const acts = recorded.events.filter((event) => event.event === "act_received");
      const raeOrigin = `Rae's Smarty on Juniper, over the link (${new URL(peer.base).host})`;
      expect(acts.every((event) => event.originLabel === raeOrigin)).toBe(true);
      expect(acts.some((event) => "peerClaimedName" in event)).toBe(false);
      expect(acts.map((event) => event.result).sort()).toEqual(["refused", "refused", "settled", "settled", "settled"]);
      // One row when the emergency key was refused, and one when the old key was refused after the re-issue.
      expect(recorded.events.filter((event) => event.event === "acts_reissue_needed")).toHaveLength(2);

      // A burst: act statements beyond 20 current ones in the window are refused before anything is written, and a
      // stop sent then is still accepted.
      const burst: number[] = [];
      for (let index = 0; index < 21; index += 1) {
        const body = JSON.stringify({ kind: "act", generation: 0, peerGeneration: (await half()).stopGeneration, actId: randomUUID(),
          requestSha256: requestHash("agent.model.read"), attempt: "status" });
        burst.push((await sendAct(k2, body)).status);
      }
      const stop = JSON.stringify({ kind: "stop", generation: 0, refusal: "stopped" });
      const stopped = await peer.post(peer.statement(k2, { toUser: rae, fromUser: remoteRae, kind: "stop", body: stop }), stop);
      expect({ last: burst[burst.length - 1], limited: burst.filter((code) => code === 429).length >= 1, stop: stopped.status })
        .toEqual({ last: 429, limited: true, stop: 200 });
    } finally {
      await peer.close();
    }
  }, 180_000);

  // ---- Receipts past their retention ----

  const readAct = (run: Run, linkId: string, actId: string) =>
    request(a.origin).get(`/api/agents/me/primary-agent-links/${linkId}/acts/${actId}`).set(run.headers);
  async function receiptsOf(s: TestServer, actId: string) {
    return s.db.select().from(primaryAgentLinkActs).where(eq(primaryAgentLinkActs.actId, actId));
  }
  async function auditRowsOf(s: TestServer, actId: string) {
    const rows = await s.db.execute(sql`select event, result, http_status from primary_agent_link_audit_events
      where act_id = ${actId} order by event`) as unknown as Array<{ event: string; result: string; http_status: number | null }>;
    return rows.map((row) => [row.event, row.result, row.http_status]);
  }

  it("refuses a read and a repeat of an act past its receipt's retention, before and after the receipt is purged, and runs nothing", async () => {
    await quietLink(4);
    const pat = await personMessageRun(a, w.oa, w.saP, w.pA);
    const read = await act(a, pat, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "expiry-read" });
    expect(read.body, JSON.stringify(read.body)).toMatchObject({ state: "settled", status: 200, result: { agentId: w.sbP } });
    const actId = read.body.actId as string;
    const fresh = await readAct(pat, w.pLinkA, actId);
    // The receipt's stored expiry passes on both servers (dated back here; the clock-move run moves the servers' clock instead).
    await a.db.update(primaryAgentLinkActs).set({ expiresAt: new Date(Date.now() - 24 * 60 * 60_000) }).where(eq(primaryAgentLinkActs.actId, actId));
    await b.db.update(primaryAgentLinkActs).set({ expiresAt: new Date(Date.now() - 24 * 60 * 60_000) }).where(eq(primaryAgentLinkActs.actId, actId));
    const received = async () => (await b.db.execute(sql`select count(*)::int as n from primary_agent_link_audit_events
      where link_id = ${w.pLinkB} and event = 'act_received'`) as unknown as Array<{ n: number }>)[0]!.n;
    const receivedBefore = await received();
    const auditBefore = [await auditRowsOf(a, actId), await auditRowsOf(b, actId)];
    const shape = (res: { status: number; body: any }) => [res.status, res.body.code ?? null, res.body.details?.state ?? res.body.state ?? null,
      res.body.details?.status ?? res.body.status ?? null, "result" in res.body ? res.body.result : "no result"];
    const expired = { read: shape(await readAct(pat, w.pLinkA, actId)),
      repeat: shape(await act(a, pat, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "expiry-read" })) };
    // A new act on the half purges what is past its retention, on each server; the audit rows stay.
    const next = await act(a, pat, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "expiry-next" });
    const purged = { receipts: [(await receiptsOf(a, actId)).length, (await receiptsOf(b, actId)).length],
      audit: [await auditRowsOf(a, actId), await auditRowsOf(b, actId)],
      read: shape(await readAct(pat, w.pLinkA, actId)),
      repeat: shape(await act(a, pat, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "expiry-read" })) };
    expect({
      fresh: [fresh.status, fresh.body.result?.agentId === w.sbP], expired, next: [next.body.state, next.body.status], purged,
      // Nothing ran again: B took only the next act, and neither audit gained a row for this one.
      receivedAdded: (await received()) - receivedBefore,
      auditUnchanged: JSON.stringify(purged.audit) === JSON.stringify(auditBefore),
    }).toEqual({
      fresh: [200, true],
      expired: { read: [410, "act_receipt_expired", "settled", 200, "no result"], repeat: [410, "act_receipt_expired", "settled", 200, "no result"] },
      next: ["settled", 200],
      purged: {
        receipts: [0, 0],
        audit: [[["act_sent", "settled", 200]], [["act_received", "settled", 200]]],
        read: [410, "act_receipt_expired", "settled", 200, "no result"],
        repeat: [410, "act_receipt_expired", "settled", 200, "no result"],
      },
      receivedAdded: 1,
      auditUnchanged: true,
    });
  }, 120_000);

  it("stores the first status query's time with an unknown outcome, so a reader at server start finds the act", async () => {
    await quietLink(6);
    const pat = await personMessageRun(a, w.oa, w.saP, w.pA);
    const read = await act(a, pat, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "due-read" });
    proxy.dropNextActAnswer();
    const sentAt = Date.now();
    const lost = await act(a, pat, w.pLinkA, { operation: "agent.model.update", idempotencyKey: "due-change",
      arguments: { model: M3, expectedConfigurationRevision: read.body.result.configurationRevision } });
    expect(lost.body.state, JSON.stringify(lost.body)).toBe("outcome_unknown");
    // At once, before the first status query is due: the start-up reader's own query, on a new database handle.
    const fresh = createDb(a.connectionString);
    let found: Array<{ actId: string; nextStatusAt: Date | null }>;
    try {
      found = await fresh.select({ actId: primaryAgentLinkActs.actId, nextStatusAt: primaryAgentLinkActs.nextStatusAt })
        .from(primaryAgentLinkActs).where(and(eq(primaryAgentLinkActs.direction, "outbound"),
          eq(primaryAgentLinkActs.state, "outcome_unknown"), isNotNull(primaryAgentLinkActs.nextStatusAt),
          eq(primaryAgentLinkActs.actId, lost.body.actId)));
    } finally {
      await fresh.$client.end({ timeout: 5 });
    }
    const due = found[0]?.nextStatusAt?.getTime() ?? null;
    const [unknown] = await receiptsOf(a, lost.body.actId);
    expect(due! - unknown!.updatedAt.getTime()).toBe(5_000);
    // The status query then settles it from B's receipt, and the change ran once.
    await vi.waitFor(async () => {
      const [row] = await a.db.select().from(primaryAgentLinkActs).where(and(eq(primaryAgentLinkActs.actId, lost.body.actId),
        eq(primaryAgentLinkActs.direction, "outbound")));
      expect(row?.state).toBe("settled");
    }, { timeout: 60_000, interval: 250 });
    const settled = await act(a, pat, w.pLinkA, { operation: "agent.model.update", idempotencyKey: "due-change",
      arguments: { model: M3, expectedConfigurationRevision: read.body.result.configurationRevision } });
    expect({
      dropped: proxy.dropped() >= 1,
      foundByStartReader: found.length,
      dueWithinFirstStep: due !== null && due > sentAt && due <= Date.now() + 5_000,
      settled: [settled.body.state, settled.body.status, settled.body.result?.model],
      changes: (await activityOf(lost.body.actId)).filter((row) => row.action === "agent.updated").length,
    }).toEqual({ dropped: true, foundByStartReader: 1, dueWithinFirstStep: true, settled: ["settled", 200, M3], changes: 1 });
  }, 120_000);

  /** Every table of the server's database, every row read as text: how many rows of each hold the text. */
  async function heldIn(s: TestServer, text: string) {
    const tables = await s.db.execute(sql`select table_schema, table_name from information_schema.tables
      where table_type = 'BASE TABLE' and table_schema not in ('pg_catalog', 'information_schema')`) as unknown as
      Array<{ table_schema: string; table_name: string }>;
    expect(tables.length).toBeGreaterThan(100);
    const holding: Record<string, number> = {};
    for (const table of tables) {
      const rows = await s.db.execute(sql`select count(*)::int as n from ${sql.identifier(table.table_schema)}.${sql.identifier(table.table_name)} t
        where strpos(t::text, ${text}) > 0`) as unknown as Array<{ n: number }>;
      if ((rows[0]?.n ?? 0) > 0) holding[`${table.table_schema}.${table.table_name}`] = rows[0]!.n;
    }
    return holding;
  }

  it("redacts the model an act changed from, in its answer and before any receipt is written, as the agent routes do", async () => {
    await quietLink(4);
    // A made-up secret-shaped value in SB-P's model, set by an instance admin through B's own route.
    const marker = `sk-proj-R3${randomUUID().replaceAll("-", "")}`;
    const planted = await request(b.origin).patch(`/api/agents/${w.sbP}`).set(asPerson(w.adminB)).send({ adapterConfig: { model: marker } });
    expect(planted.status, JSON.stringify(planted.body)).toBe(200);
    const before = await configuration(b, w.adminB, w.sbP);
    const heldBefore = [await heldIn(a, marker), await heldIn(b, marker)];
    const pat = await personMessageRun(a, w.oa, w.saP, w.pA);
    const args = { model: M2, expectedConfigurationRevision: before.configurationRevision };
    const changed = await act(a, pat, w.pLinkA, { operation: "agent.model.update", idempotencyKey: "marker-change", arguments: args });
    const repeat = await act(a, pat, w.pLinkA, { operation: "agent.model.update", idempotencyKey: "marker-change", arguments: args });
    const read = await readAct(pat, w.pLinkA, changed.body.actId);
    const receipts = [...await receiptsOf(a, changed.body.actId), ...await receiptsOf(b, changed.body.actId)];
    const heldAfter = [await heldIn(a, marker), await heldIn(b, marker)];
    expect({
      routeRead: before.adapterConfig.model,
      changed: [changed.status, changed.body.state, changed.body.status, changed.body.result?.previousModel, changed.body.result?.model],
      repeat: [repeat.body.replayed, repeat.body.result?.previousModel],
      read: [read.status, read.body.result?.previousModel],
      stored: receipts.map((row) => [row.direction, (row.projection as any)?.result?.previousModel]).sort(),
      answersHold: [changed.text, repeat.text, read.text].some((text) => text.includes(marker)),
      heldBefore,
      heldAfter,
      nowSaved: (await configuration(b, w.adminB, w.sbP)).adapterConfig.model,
    }).toEqual({
      routeRead: "***REDACTED***",
      changed: [201, "settled", 200, "***REDACTED***", M2],
      repeat: [true, "***REDACTED***"],
      read: [200, "***REDACTED***"],
      stored: [["inbound", "***REDACTED***"], ["outbound", "***REDACTED***"]],
      answersHold: false,
      // Before the act only the agent's own saved configuration on B holds it; after the change no table on either
      // server does.
      heldBefore: [{}, { "public.agents": 1 }],
      heldAfter: [{}, {}],
      nowSaved: M2,
    });
  }, 120_000);

  it("keeps acts to their own company: a colliding act id, another company's comment and an unmapped person find nothing and write nothing", async () => {
    await quietLink(2);
    const counts = async () => Promise.all([a, b].map(async (s) => (await s.db.execute(sql`select
      (select count(*)::int from primary_agent_link_acts) as receipts,
      (select count(*)::int from primary_agent_link_audit_events where act_id is not null) as audit`) as unknown as Array<Record<string, number>>)[0]));
    const results: Record<string, unknown> = {};

    // An act settled on Bluebird's half, and a second company on B whose own half is asked about the same act id.
    const pat = await personMessageRun(a, w.oa, w.saP, w.pA);
    const settled = await act(a, pat, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "collide-read" });
    expect(settled.body.state).toBe("settled");
    const bluebirdReceipt = JSON.stringify(await receiptsOf(b, settled.body.actId));
    const peer = await madeUpPeer();
    try {
      const cedar = await company(b, "Cedar");
      await member(b, cedar, w.adminB, "owner");
      const sam = await person(b, "Sam");
      await member(b, cedar, sam);
      await grantConfigure(b, w.adminB, cedar, sam, "operator");
      await agent(b, cedar, "Sam's primary agent", sam, true);
      const remoteSam = `remote-${randomUUID()}`;
      const cedarHalf = await makeLink(b, w.adminB, cedar, sam, { server: peer.base, companyId: peer.companyId, userId: remoteSam, companyName: "Juniper" });
      const k1 = peer.keys()[0]!;
      // The made-up server's statement to Cedar's half, signed with its key, in the link's statement form.
      const toCedar = (kind: string, body: string) => {
        const part = (value: unknown) => Buffer.from(JSON.stringify(value)).toString("base64url");
        const now = Math.floor(Date.now() / 1000);
        const header = part({ alg: "ES256", typ: "paperclip-primary-agent-link+jwt", kid: k1.kid });
        const claims = part({ iss: `${peer.base}/oidc/companies/${peer.companyId}/primary-agent-links`, sub: `primary-agent-link-user:${remoteSam}`,
          aud: `${b.origin}${EXCHANGE}`, to_company: cedar, to_user: sam, kind, body_sha256: createHash("sha256").update(body).digest("hex"),
          iat: now, nbf: now, exp: now + 60, jti: randomUUID() });
        const signature = sign("sha256", Buffer.from(`${header}.${claims}`), { key: k1.privateKey, dsaEncoding: "ieee-p1363" }).toString("base64url");
        return peer.post(`${header}.${claims}.${signature}`, body);
      };
      const hello = JSON.stringify({ kind: "hello", generation: 0 });
      expect((await toCedar("hello", hello)).status).toBe(200);
      const [half] = await b.db.select().from(primaryAgentLinks).where(eq(primaryAgentLinks.id, cedarHalf));
      const before = await counts();
      const status = JSON.stringify({ kind: "act", generation: 0, peerGeneration: half!.stopGeneration, actId: settled.body.actId,
        requestSha256: requestHash("agent.model.read"), attempt: "status" });
      const asked = await toCedar("act", status);
      results.collidingActId = [asked.status, asked.body?.result, JSON.stringify(await counts()) === JSON.stringify(before),
        JSON.stringify(await receiptsOf(b, settled.body.actId)) === bluebirdReceipt];
    } finally {
      await peer.close();
    }

    // A comment Pat wrote in another company on A (his chat in Aspen), named by a run of his chat in Acorn.
    const aspenChat = await chatOf(a, w.oa2, w.sa2P, w.pA);
    const aspenComment = await request(a.origin).post(`/api/issues/${aspenChat}/comments`).set(asPerson(w.pA))
      .send({ body: "A message in Aspen.", clientRequestId: randomUUID() });
    expect(aspenComment.status, JSON.stringify(aspenComment.body)).toBe(201);
    const before = await counts();
    const joined = await personMessageRun(a, w.oa, w.saP, w.pA);
    await a.db.update(heartbeatRuns).set({ contextSnapshot: { issueId: joined.issueId, wakeCommentIds: [joined.commentId, aspenComment.body.id] } })
      .where(eq(heartbeatRuns.id, joined.runId));
    results.joinedOtherCompanyComment = (await act(a, joined, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "other-company-joined" })).body.code;
    const acornChat = await chatOf(a, w.oa, w.saP, w.pA);
    const started = await startRun(a, { companyId: w.oa, agentId: w.saP, issueId: acornChat, responsibleUserId: w.pA, keyUserId: w.pA,
      receiptId: await chatReceipt(a, { companyId: w.oa, agentId: w.saP, issueId: acornChat, commentId: aspenComment.body.id, byId: w.pA }) });
    results.startedByOtherCompanyComment = (await act(a, started, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "other-company-start" })).body.code;
    // A person with no link (Cy) names Pat's link.
    const cy = await personMessageRun(a, w.oa, w.saCy, w.cyA);
    results.unmapped = (await act(a, cy, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "unmapped" })).body.code;
    results.nothingWritten = JSON.stringify(await counts()) === JSON.stringify(before);
    expect(results).toEqual({
      collidingActId: [200, "not_found", true, true],
      joinedOtherCompanyComment: "origin_mixed",
      startedByOtherCompanyComment: "origin_not_person",
      unmapped: "not_link_person",
      nothingWritten: true,
    });
  }, 180_000);

  it("purges a receipt past its seven days at server start, with no act on its half, and keeps its audit row", async () => {
    await quietLink(2);
    const pat = await personMessageRun(a, w.oa, w.saP, w.pA);
    const read = await act(a, pat, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "purge-read" });
    expect(read.body.state).toBe("settled");
    const actId = read.body.actId as string;
    const kept = [(await receiptsOf(a, actId)).length, (await receiptsOf(b, actId)).length];
    // Seven days pass for this receipt on both servers (its stored expiry dated back; the clock-move run moves the
    // servers' clocks instead). Then each server starts again on its database, and no act is sent on the half.
    for (const s of [a, b]) {
      await s.db.update(primaryAgentLinkActs).set({ expiresAt: new Date(Date.now() - 60_000) }).where(eq(primaryAgentLinkActs.actId, actId));
    }
    const stops: Array<() => Promise<void>> = [];
    try {
      for (const s of [a, b]) stops.push(await s.restart());
      await vi.waitFor(async () => {
        expect([(await receiptsOf(a, actId)).length, (await receiptsOf(b, actId)).length]).toEqual([0, 0]);
      }, { timeout: 30_000, interval: 250 });
    } finally {
      for (const stop of stops) await stop();
    }
    expect({ kept, gone: [(await receiptsOf(a, actId)).length, (await receiptsOf(b, actId)).length],
      audit: [await auditRowsOf(a, actId), await auditRowsOf(b, actId)],
      read: (await readAct(pat, w.pLinkA, actId)).body.code,
    }).toEqual({ kept: [1, 1], gone: [0, 0],
      audit: [[["act_sent", "settled", 200]], [["act_received", "settled", 200]]],
      read: "act_receipt_expired" });
  }, 120_000);

  it("ends the half when SB-P is replaced as Pat's primary agent, and refuses an act after", async () => {
    await quietLink(3);
    const next = await agent(b, w.ob, "Pat's next primary agent", undefined, true);
    const set = await request(b.origin).put(`/api/companies/${w.ob}/primary-agents/${w.pB}`).set(asPerson(w.adminB)).send({ primaryAgentId: next });
    expect(set.status, JSON.stringify(set.body)).toBe(200);
    const pat = await personMessageRun(a, w.oa, w.saP, w.pA);
    const res = await act(a, pat, w.pLinkA, { operation: "agent.model.read", idempotencyKey: "after-replace" });
    expect(res.body).toMatchObject({ state: "settled", refusal: { code: "stopped" } });
    const half = await adminLink(b, w.adminB, w.ob, w.pLinkB);
    expect(half.state).toBe("stopped");
  }, 120_000);

  // ---- An attempt that is lost, late or overtaken ----

  /** One more person with a link of their own, so these acts share no statement slots or hourly count with the others. */
  async function linkedPerson(name: string) {
    const [userA, userB] = [await person(a, name), await person(b, name)];
    await member(a, w.oa, userA);
    await member(b, w.ob, userB);
    await grantConfigure(b, w.adminB, w.ob, userB, "owner");
    const agentA = await agent(a, w.oa, `${name}'s primary agent`, userA);
    const target = await agent(b, w.ob, `${name}'s primary agent there`, userB, true);
    const linkA = await makeLink(a, w.adminA, w.oa, userA, { server: b.origin, companyId: w.ob, userId: userB, companyName: "Bluebird" });
    const linkB = await makeLink(b, w.adminB, w.ob, userB, { server: a.origin, companyId: w.oa, userId: userA, companyName: "Acorn" });
    /** A change of the model, bound to the revision it was asked at; each call sends it from the given run. */
    const change = async (idempotencyKey: string) => {
      const { adapterConfig, configurationRevision } = await configuration(b, w.adminB, target);
      const model = adapterConfig.model === M2 ? M3 : M2;
      return { model, send: (run: Run) => act(a, run, linkA, { operation: "agent.model.update", idempotencyKey,
        arguments: { model, expectedConfigurationRevision: configurationRevision } }) };
    };
    return {
      userA, agentA, linkA, linkB, change,
      message: (write?: (issueId: string) => Promise<string>) => personMessageRun(a, w.oa, agentA, userA, write),
      saved: async () => (await configuration(b, w.adminB, target)).adapterConfig.model,
      onB: async (verb: "admin-stop" | "admin-restart") => {
        const res = await request(b.origin).post(`/api/companies/${w.ob}/primary-agent-links/${linkB}/${verb}`).set(asPerson(w.adminB)).send({});
        expect(res.status, JSON.stringify(res.body)).toBe(200);
      },
      /** A's receipt once A's own status query has settled it. */
      settled: (run: Run, actId: string) => vi.waitFor(async () => {
        const res = await request(a.origin).get(`/api/agents/me/primary-agent-links/${linkA}/acts/${actId}`).set(run.headers);
        expect(res.body.state).not.toBe("outcome_unknown");
        return res;
      }, { timeout: 60_000, interval: 250 }),
    };
  }
  const shapeOf = (res: { body: any }) => [res.body.state, res.body.status, res.body.refusal?.code ?? null];
  const changesOf = async (actId: string) => (await activityOf(actId)).filter((row) => row.action === "agent.updated").length;
  /** Moves the act's last attempt back in A's database, past the time in which B could still accept it. */
  const age = (actId: string) => a.db.execute(sql`update primary_agent_link_acts set last_attempt_at = last_attempt_at - interval '125 seconds'
    where act_id = ${actId} and direction = 'outbound'`);
  /** The run and the person's message that each server's receipt and audit row name. B's rows name neither. */
  async function originsOf(s: TestServer, actId: string) {
    return await s.db.execute(sql`select r.source_run_id as receipt_run, e.run_id as audit_run, e.origin_comment_id as message
      from primary_agent_link_acts r join primary_agent_link_audit_events e on e.act_id = r.act_id and e.link_id = r.link_id
      where r.act_id = ${actId}`) as unknown as Array<Record<string, string | null>>;
  }
  const from = (run: Run & { commentId: string }) => [{ receipt_run: run.runId, audit_run: run.runId, message: run.commentId }];
  const unnamed = [{ receipt_run: null, audit_run: null, message: null }];
  const settledOnce = [[["act_sent", "settled", 200]], [["act_received", "settled", 200]]];

  it("keeps an act unknown while an attempt can still arrive, settles it when it does, and sends it again only after that", async () => {
    const noor = await linkedPerson("Noor");
    // The first attempt is held in transit. A asks, and B has no record of it: it can still arrive, so nothing is settled.
    const late = await noor.change("late");
    const first = await noor.message();
    proxy.holdNextAct();
    const sent = await late.send(first);
    const later = await noor.message();
    const missed = await late.send(later);
    // It arrives and B makes the change. Nobody sends it again; A's own next query learns of it.
    const delivered = await proxy.deliverHeldAct();
    const learned = await noor.settled(later, sent.body.actId);
    expect({
      answers: [shapeOf(sent), shapeOf(missed)], delivered: [delivered.status, delivered.body.status], learned: shapeOf(learned),
      changes: await changesOf(sent.body.actId), saved: await noor.saved() === late.model,
      audits: [await auditRowsOf(a, sent.body.actId), await auditRowsOf(b, sent.body.actId)],
      // The run and message that sent the attempt that ran, not the ones that asked about it.
      origins: [await originsOf(a, sent.body.actId), await originsOf(b, sent.body.actId)],
    }).toEqual({
      answers: [["outcome_unknown", null, null], ["outcome_unknown", null, null]], delivered: [200, 200], learned: ["settled", 200, null],
      changes: 1, saved: true, audits: settledOnce, origins: [from(first), unnamed],
    });

    // An attempt that never arrives: not executed once B could no longer accept it, and then it may be sent again.
    const lost = await noor.change("lost");
    const one = await noor.message();
    proxy.holdNextAct();
    const gone = await lost.send(one);
    const early = await lost.send(one);
    const none = (await inboundActs(noor.linkB)).filter((row) => row.actId === gone.body.actId).length;
    await age(gone.body.actId);
    const over = await lost.send(one);
    const two = await noor.message();
    const again = await lost.send(two);
    expect({
      answers: [gone, early, over, again].map(shapeOf), none, changes: await changesOf(gone.body.actId), saved: await noor.saved() === lost.model,
      audits: [await auditRowsOf(a, gone.body.actId), await auditRowsOf(b, gone.body.actId)],
      origins: [await originsOf(a, gone.body.actId), await originsOf(b, gone.body.actId)],
    }).toEqual({
      answers: [["outcome_unknown", null, null], ["outcome_unknown", null, null], ["not_executed", null, null], ["settled", 200, null]],
      none: 0, changes: 1, saved: true, audits: settledOnce, origins: [from(two), unnamed],
    });

    // One request delivered twice, the second answer returned: B took the first copy, so its refusal of the second settles nothing.
    const twice = await noor.change("twice");
    let copied: { body: any } | null = null;
    proxy.beforeNextRun(async (copy) => { copied = await copy(); });
    const replayed = await twice.send(two);
    expect([copied!.body.status, shapeOf(replayed), shapeOf(await noor.settled(two, replayed.body.actId)), await changesOf(replayed.body.actId)])
      .toEqual([200, ["outcome_unknown", null, null], ["settled", 200, null], 1]);

    // Sent again after that, and refused: no earlier attempt is left, so the refusal is the act's outcome.
    const refusedLater = await noor.change("refused");
    proxy.holdNextAct();
    const unsent = await refusedLater.send(two);
    await age(unsent.body.actId);
    const notRun = await refusedLater.send(two);
    proxy.beforeNextRun(() => noor.onB("admin-stop"));
    const refused = await refusedLater.send(two);
    expect({ answers: [unsent, notRun, refused].map(shapeOf), changes: await changesOf(unsent.body.actId),
      audits: [await auditRowsOf(a, unsent.body.actId), await auditRowsOf(b, unsent.body.actId)] }).toEqual({
      answers: [["outcome_unknown", null, null], ["not_executed", null, null], ["settled", 409, "stopped"]], changes: 0,
      audits: [[["act_sent", "refused", 409]], []] });
  }, 240_000);

  it("ignores a miss about an earlier attempt that arrives after the act was sent again", async () => {
    const ravi = await linkedPerson("Ravi");
    const run = await ravi.message();
    const { send } = await ravi.change("overtaken");
    proxy.holdNextAct();
    const first = await send(run);
    const { actId } = first.body;
    await age(actId);
    // Two queries about the first attempt: B's answer to one is held, the other allows the second attempt.
    const held = proxy.holdNextStatusAnswer();
    const slow = send(run).then((res) => res);
    const miss = await held;
    const allowed = await send(run);
    // B runs the second attempt, and its answer is lost. Then the held miss arrives.
    proxy.dropNextActAnswer();
    const second = await send(run);
    miss.release();
    const overtaken = await slow;
    const learned = await ravi.settled(run, actId);
    expect({ held: miss.result, answers: [first, allowed, second].map(shapeOf), overtaken: overtaken.body.state !== "not_executed",
      learned: shapeOf(learned), changes: await changesOf(actId), audits: [await auditRowsOf(a, actId), await auditRowsOf(b, actId)] }).toEqual({
      held: "not_found", answers: [["outcome_unknown", null, null], ["not_executed", null, null], ["outcome_unknown", null, null]],
      overtaken: true, learned: ["settled", 200, null], changes: 1, audits: settledOnce });
  }, 180_000);

  // ---- The lifetime act audit limits (last: these fill halves and companies of their own, and no audit row is ever removed) ----

  /**
   * Earlier acts' rows go straight into the test database: at 60 an hour, 50,000 of them take more than a month. A
   * company's limit is filled over three halves that ended, beside the one half that is already full.
   */
  async function earlierActs(s: TestServer, linkId: string, limit: "half" | "company", room: number) {
    const rows = (half: string, count: number) => s.db.execute(sql`insert into primary_agent_link_audit_events
      (company_id, link_id, event, direction, act_id, actor_type, actor_id, created_at)
      select company_id, id, 'act_received', 'inbound', gen_random_uuid(), 'agent', 'earlier', now() - interval '30 days'
      from primary_agent_links cross join generate_series(1, ${count}::int) where id = ${half}`);
    if (limit === "half") return void await rows(linkId, 50_000 - room);
    for (const count of [50_000, 50_000, 50_000 - room]) {
      const [ended] = await s.db.execute(sql`insert into primary_agent_links
        (company_id, user_id, peer_server, peer_company_id, peer_user_id, checked_at, local_issuer, ended_at, ended_reason)
        select company_id, user_id, peer_server, gen_random_uuid(), peer_user_id, checked_at, local_issuer, now(), 'primary_agent_replaced'
        from primary_agent_links where id = ${linkId} returning id`) as unknown as Array<{ id: string }>;
      await rows(ended!.id, count);
    }
  }
  /** What a company holds for its acts: the budget's rows, every audit row, receipts and used statements. */
  async function held(s: TestServer, companyId: string) {
    const [row] = await s.db.execute(sql`select
      (select count(*)::int from primary_agent_link_audit_events where company_id = ${companyId} and event in ('act_sent', 'act_received')) as acts,
      (select count(*)::int from primary_agent_link_audit_events where company_id = ${companyId}) as audit,
      (select count(*)::int from primary_agent_link_acts where company_id = ${companyId}) as receipts,
      (select count(*)::int from primary_agent_link_seen_statements where company_id = ${companyId} and kind = 'act') as statements`) as unknown as
      Array<{ acts: number; audit: number; receipts: number; statements: number }>;
    return row!;
  }

  it("settles an act both servers recorded when the act audit limit is full, on either server, and refuses only a new act there", async () => {
    const full = { receiver: { s: b, companyId: await company(b, "Beech") }, sender: { s: a, companyId: await company(a, "Alder") } };
    await member(b, full.receiver.companyId, w.adminB, "owner");
    await member(a, full.sender.companyId, w.adminA, "owner");
    const results: Record<string, unknown> = {};
    for (const [side, limit] of [["receiver", "half"], ["receiver", "company"], ["sender", "half"], ["sender", "company"]] as const) {
      const { s, companyId } = full[side];
      const [companyA, companyB] = side === "receiver" ? [w.oa, companyId] : [companyId, w.ob];
      const [userA, userB] = [await person(a, "Lee"), await person(b, "Lee")];
      await member(a, companyA, userA);
      await member(b, companyB, userB);
      await grantConfigure(b, w.adminB, companyB, userB, "owner");
      const agentA = await agent(a, companyA, "Lee's primary agent", userA);
      const target = await agent(b, companyB, "Lee's primary agent there", userB, true);
      const linkA = await makeLink(a, w.adminA, companyA, userA, { server: b.origin, companyId: companyB, userId: userB, companyName: "There" });
      const linkB = await makeLink(b, w.adminB, companyB, userB, { server: a.origin, companyId: companyA, userId: userA, companyName: "Here" });
      // Room for two more acts.
      await earlierActs(s, side === "receiver" ? linkB : linkA, limit, 2);
      const run = await personMessageRun(a, companyA, agentA, userA);
      const change = async (idempotencyKey: string, model: string, expectedConfigurationRevision: string) =>
        (await act(a, run, linkA, { operation: "agent.model.update", idempotencyKey, arguments: { model, expectedConfigurationRevision } }));
      const read = () => act(a, run, linkA, { operation: "agent.model.read", idempotencyKey: "lost" });
      const { configurationRevision } = await configuration(b, w.adminB, target);

      // The first attempt of a change is held in transit, and a status query finds nothing: it can still arrive.
      proxy.holdNextAct();
      const late = await change("late", M2, configurationRevision);
      const missing = await change("late", M2, configurationRevision);
      // A read takes the next place, and its answer is lost.
      proxy.dropNextActAnswer();
      const lost = await read();
      // Now the held change arrives, and B makes it. The limit is full.
      const delivered = await proxy.deliverHeldAct();
      const before = await held(s, companyId);

      const asked = await read();
      const again = await change("late", M2, configurationRevision);
      const after = await held(s, companyId);
      const receivedBefore = (await inboundActs(linkB)).length;
      const next = await change("next", M3, (await configuration(b, w.adminB, target)).configurationRevision);
      results[`${side} ${limit}`] = {
        firstAnswers: [late.body.state, missing.body.state, lost.body.state], delivered: [delivered.status, delivered.body.result, delivered.body.status],
        lostAnswer: [asked.body.actId === lost.body.actId, asked.body.state, asked.body.status, asked.body.result?.agentId === target],
        lateArrival: [again.body.actId === late.body.actId, again.body.state, again.body.status, again.body.result?.model],
        audits: [await auditRowsOf(a, late.body.actId), await auditRowsOf(b, late.body.actId)],
        changes: (await activityOf(late.body.actId)).filter((row) => row.action === "agent.updated").length,
        acts: [before.acts, after.acts], added: [after.audit - before.audit, after.receipts - before.receipts],
        next: [next.status, next.body.state ?? null, next.body.status ?? null, next.body.refusal?.code ?? next.body.code],
        nextAdded: JSON.stringify(await held(s, companyId)) === JSON.stringify(after), nextReceived: (await inboundActs(linkB)).length - receivedBefore,
        saved: (await configuration(b, w.adminB, target)).adapterConfig.model,
      };
    }
    const settled = { firstAnswers: ["outcome_unknown", "outcome_unknown", "outcome_unknown"], delivered: [200, "settled", 200],
      lostAnswer: [true, "settled", 200, true], lateArrival: [true, "settled", 200, M2],
      audits: [[["act_sent", "settled", 200]], [["act_received", "settled", 200]]], changes: 1, added: [0, 0], nextAdded: true, nextReceived: 0, saved: M2 };
    // The receiver refuses over the exchange, so the sender settles the new act as refused; the sender refuses its own at once.
    const there = [201, "settled", 429, "act_audit_limit"];
    const here = [429, null, null, "act_audit_limit"];
    expect(results).toEqual({
      "receiver half": { ...settled, acts: [50_000, 50_000], next: there }, "receiver company": { ...settled, acts: [200_000, 200_000], next: there },
      "sender half": { ...settled, acts: [50_000, 50_000], next: here }, "sender company": { ...settled, acts: [200_000, 200_000], next: here },
    });
  }, 240_000);

  it("adds no act audit row at a full limit for a repeat, for another request under the same id or for a status query", async () => {
    const peer = await madeUpPeer();
    try {
      const rey = await person(b, "Rey");
      await member(b, w.ob, rey);
      await grantConfigure(b, w.adminB, w.ob, rey, "operator");
      const reyAgent = await agent(b, w.ob, "Rey's primary agent", rey, true);
      const remoteRey = `remote-${randomUUID()}`;
      const linkId = await makeLink(b, w.adminB, w.ob, rey, { server: peer.base, companyId: peer.companyId, userId: remoteRey, companyName: "Juniper" });
      const send = (kind: string, value: Record<string, unknown>) => {
        const body = JSON.stringify({ kind, generation: 0, ...value });
        return peer.post(peer.statement(peer.keys()[0]!, { toUser: rey, fromUser: remoteRey, kind, body }), body);
      };
      expect((await send("hello", {})).status).toBe(200);
      const [half] = await b.db.select().from(primaryAgentLinks).where(eq(primaryAgentLinks.id, linkId));
      const peerGeneration = half!.stopGeneration;
      const run = (actId: string, args: Record<string, unknown> = {}) => send("act", { peerGeneration, actId, attempt: "run",
        operation: "agent.model.read", arguments: args, requestSha256: requestHash("agent.model.read", args) });
      const query = (actId: string) => send("act", { peerGeneration, actId, attempt: "status", requestSha256: requestHash("agent.model.read") });
      const shape = (res: { status: number; body: any }) => [res.status, res.body.code ?? res.body.result, res.body.status ?? null, res.body.replayed ?? null];
      await earlierActs(b, linkId, "half", 1);
      const known = randomUUID();
      const rows = async () => {
        const [row] = await b.db.execute(sql`select
          (select count(*)::int from primary_agent_link_audit_events where link_id = ${linkId} and event = 'act_received') as acts,
          (select count(*)::int from primary_agent_link_seen_statements where link_id = ${linkId} and kind = 'act') as statements`) as unknown as
          Array<{ acts: number; statements: number }>;
        return [row!.acts, row!.statements, (await inboundActs(linkId)).length];
      };
      const seen: unknown[] = [];
      const step = async (name: string, res: Promise<{ status: number; body: any }>) => { seen.push([name, ...shape(await res), await rows()]); };
      await step("the last place", run(known));
      await step("a repeat", run(known));
      await step("another request", run(known, { agentId: reyAgent }));
      await step("a status query", query(known));
      await step("a new act", run(randomUUID()));
      // Its receipt goes after seven days (dated back here), and a server start purges it: the audit row alone still answers.
      await b.db.update(primaryAgentLinkActs).set({ expiresAt: new Date(Date.now() - 60_000) }).where(eq(primaryAgentLinkActs.actId, known));
      const stop = await b.restart();
      await vi.waitFor(async () => { expect(await inboundActs(linkId)).toEqual([]); }, { timeout: 30_000, interval: 250 });
      await stop();
      await step("a repeat after the purge", run(known));
      expect(seen).toEqual([
        ["the last place", 200, "settled", 200, false, [50_000, 1, 1]],
        ["a repeat", 200, "settled", 200, true, [50_000, 2, 1]],
        ["another request", 409, "idempotency_conflict", null, null, [50_000, 3, 1]],
        ["a status query", 200, "settled", 200, true, [50_000, 4, 1]],
        ["a new act", 429, "act_audit_limit", null, null, [50_000, 4, 1]],
        ["a repeat after the purge", 200, "settled", 200, true, [50_000, 5, 0]],
      ]);
    } finally {
      await peer.close();
    }
  }, 120_000);

  /** An act of the person's that never reached B, so that a later run may send it again. */
  async function lostAct(who: Awaited<ReturnType<typeof linkedPerson>>, key: string) {
    const change = await who.change(key);
    const run = await who.message();
    proxy.holdNextAct();
    const unsent = await change.send(run);
    await age(unsent.body.actId);
    expect(shapeOf(await change.send(run))).toEqual(["not_executed", null, null]);
    return { ...change, actId: unsent.body.actId as string };
  }
  /** A board key the person makes for themself on the server's own route. */
  async function boardKeyOf(userId: string) {
    const made = await request(a.origin).post("/api/board-api-keys").set(asPerson(userId)).send({ name: "Script", requestedCompanyId: w.oa });
    expect(made.status, JSON.stringify(made.body)).toBe(201);
    return { authorization: `Bearer ${made.body.token ?? made.body.key}` };
  }
  /** An outside assistant the person connects: registered, consented to by them, and calling the public tool endpoint with its own token. */
  async function assistantOf(userId: string) {
    const redirect = "http://127.0.0.1:9/callback";
    const verifier = randomBytes(32).toString("base64url");
    const resource = `${a.origin}/mcp/paperclip`;
    const client = await request(a.origin).post("/mcp/oauth/register").send({ client_name: "Outside assistant", redirect_uris: [redirect] });
    const asked = await request(a.origin).get("/mcp/oauth/authorize").redirects(0).query({ client_id: client.body.client_id, redirect_uri: redirect,
      response_type: "code", resource, scope: "paperclip:read paperclip:write", code_challenge_method: "S256",
      code_challenge: createHash("sha256").update(verifier).digest("base64url") });
    const consent = await request(a.origin).post(`/api/mcp/requests/${asked.headers.location!.split("?")[0]!.split("/").at(-1)}/consent`)
      .set({ ...asPerson(userId), origin: a.origin }).send({ decision: "approve", companyId: w.oa, allowWrites: true });
    expect(consent.status, JSON.stringify(consent.body)).toBe(200);
    const token = await request(a.origin).post("/mcp/oauth/token").type("form").send({ grant_type: "authorization_code", client_id: client.body.client_id,
      redirect_uri: redirect, resource, code: new URL(consent.body.redirectUrl).searchParams.get("code"), code_verifier: verifier });
    return async (issueId: string) => {
      const said = await request(a.origin).post("/mcp/paperclip")
        .set({ authorization: `Bearer ${token.body.access_token}`, accept: "application/json, text/event-stream" })
        .send({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name: "paperclip_add_comment",
          arguments: { companyId: w.oa, taskId: issueId, requestId: randomUUID(), body: "Please check the other company's agent." } } });
      const id = said.body.result?.structuredContent?.comment?.id;
      expect(id, JSON.stringify(said.body)).toBeDefined();
      return id as string;
    };
  }
  /** Joins a message to the run as one more request of the run's: bound to it, and named in its context. */
  async function joins(run: Run & { commentId: string }, messageId: string) {
    const bound = await a.db.update(agentWakeupRequests).set({ status: "claimed", reason: "issue_commented", runId: run.runId })
      .where(eq(agentWakeupRequests.idempotencyKey, `conversation-comment:${messageId}`)).returning();
    expect(bound.length, "the message's own request").toBe(1);
    await a.db.update(heartbeatRuns).set({ contextSnapshot: { issueId: run.issueId, wakeCommentIds: [run.commentId, messageId] } })
      .where(eq(heartbeatRuns.id, run.runId));
    return run;
  }
  /** The records that a message steered into the live turn leaves: the identity the run reserves for it before it is sent, and what the provider acknowledged. */
  async function steers(run: Run, messageId: string | null, status = "accepted", acknowledged?: string) {
    await a.db.delete(runIdentityContexts).where(and(eq(runIdentityContexts.runId, run.runId), eq(runIdentityContexts.cause, "steering")));
    await a.db.insert(runIdentityContexts).values({ companyId: w.oa, runId: run.runId, revision: 90, messageId, cause: "steering",
      correlationId: `message:${messageId}`, status });
    await a.db.update(heartbeatRuns).set({ resultJson: acknowledged ? { queuedSteeringAcknowledgements: { [acknowledged]: {} } } : null })
      .where(eq(heartbeatRuns.id, run.runId));
  }

  it("takes an act only from the run's own token, and not from a stored key that names the run", async () => {
    const kit = await linkedPerson("Kit");
    const lost = await lostAct(kit, "kit-lost");
    const next = await kit.change("kit-new");
    const before = await kit.saved();
    const run = await kit.message();
    const named = { ...run, headers: { ...run.headers, authorization: `Bearer ${await agentKey(a, w.oa, kit.agentA, kit.userA)}` } };
    const answers = [await next.send(named), await lost.send(named)];
    expect(answers.map((res) => [res.status, res.body.code])).toEqual([[403, "run_not_task_bound"], [403, "run_not_task_bound"]]);
    expect(answers[0]!.body.error).toContain("must come from the run itself");
    expect([await kit.saved(), await inboundActs(kit.linkB)]).toEqual([before, []]);
    // Reading the links stays open to the key, and the run's own token acts.
    expect((await list(a, named)).status).toBe(200);
    expect(shapeOf(await lost.send(run))).toEqual(["settled", 200, null]);
    expect(await kit.saved()).toBe(lost.model);
  }, 120_000);

  it("counts only a message the person sent signed in, whether it starts the run or joins it, for a new act and for one sent again", async () => {
    const lee = await linkedPerson("Lee");
    const lost = await lostAct(lee, "lee-lost");
    const next = await lee.change("lee-new");
    const before = await lee.saved();
    const key = await boardKeyOf(lee.userA);
    const own = (issueId: string) => writeAs(a, asPerson(lee.userA), issueId);
    const codes = async (run: Run) => [(await next.send(run)).body.code, (await lost.send(run)).body.code];
    /** A turn that the other message starts, then one that the person's message starts and the other joins. */
    const turns = async (other: typeof own) => {
      const starts = await codes(await lee.message(other));
      const run = await lee.message();
      return { starts, joins: await codes(await joins(run, await other(run.issueId))) };
    };
    const refused = { starts: ["origin_not_person", "origin_not_person"], joins: ["origin_mixed", "origin_mixed"] };
    expect({ assistant: await turns(await assistantOf(lee.userA)), boardKey: await turns((issueId) => writeAs(a, key, issueId)) })
      .toEqual({ assistant: refused, boardKey: refused });
    // A message from before the mark existed has none.
    expect(await turns(async (issueId) => {
      const id = await own(issueId);
      await a.db.update(issueComments).set({ senderCredential: null }).where(eq(issueComments.id, id));
      return id;
    })).toEqual(refused);
    expect([await lee.saved(), await inboundActs(lee.linkB)]).toEqual([before, []]);
    // Two messages of the person's own, both sent signed in, act.
    const both = await lee.message();
    expect(shapeOf(await lost.send(await joins(both, await own(both.issueId))))).toEqual(["settled", 200, null]);
  }, 240_000);

  it("counts a message only as its chat delivered it, not when a caller wakes the agent with an old one", async () => {
    const zoe = await linkedPerson("Zoe");
    const lost = await lostAct(zoe, "zoe-lost");
    const next = await zoe.change("zoe-new");
    const before = await zoe.saved();
    const old = await zoe.message();
    // The control: as the chat delivered it, the message starts a run that acts.
    expect(shapeOf(await act(a, old, zoe.linkA, { operation: "agent.model.read", idempotencyKey: "zoe-read" }))).toEqual(["settled", 200, null]);
    const kept = (await inboundActs(zoe.linkB)).map((row) => row.actId);
    const key = await boardKeyOf(zoe.userA);
    /** The person's key wakes the agent and names the old message as the chat's delivery would. Returns the request the server saved. */
    const wake = async (route: string, more: Record<string, unknown> = {}) => {
      const since = new Date();
      const res = await request(a.origin).post(`/api/agents/${zoe.agentA}/${route}`).set(key).send({ source: "on_demand", triggerDetail: "manual",
        reason: "issue_commented", idempotencyKey: `conversation-comment:${old.commentId}`,
        payload: { issueId: old.issueId, commentId: old.commentId, _paperclipWakeContext: { source: "issue.comment" }, manualUserWake: false }, ...more });
      const [saved] = await a.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, zoe.agentA),
        gte(agentWakeupRequests.requestedAt, since))).orderBy(desc(agentWakeupRequests.requestedAt)).limit(1);
      return { status: res.status, saved };
    };
    const codes = async (run: Run) => [(await next.send(run)).body.code, (await lost.send(run)).body.code];
    // A message that waited behind another turn has a reason of its own, and so has the refusal.
    const reason = (value: string) => a.db.update(agentWakeupRequests).set({ reason: value }).where(eq(agentWakeupRequests.runId, old.runId));
    await reason("issue_execution_promoted");
    const waited = await next.send(old);
    expect([waited.status, waited.body.code]).toEqual([403, "origin_not_person"]);
    expect(waited.body.error).toContain("had waited behind another one");
    await reason("issue_commented");
    // Joined to the person's live turn, as one more request of the run.
    const joined = await wake("wakeup");
    expect(joined.saved, `${joined.status}`).toBeDefined();
    await a.db.update(agentWakeupRequests).set({ status: "claimed", reason: "issue_commented", runId: old.runId }).where(eq(agentWakeupRequests.id, joined.saved!.id));
    expect(await codes(old)).toEqual(["origin_mixed", "origin_mixed"]);
    // As the start of a run: from both wake routes, and as a retry of the old run, which may name no message.
    const started: Record<string, unknown> = {};
    for (const [name, route, more] of [["retry", "wakeup", { failedRunId: old.runId, reason: "retry_failed_run", payload: undefined, idempotencyKey: undefined }],
      ["wakeup", "wakeup", {}], ["invoke", "heartbeat/invoke", {}]] as const) {
      await a.db.update(heartbeatRuns).set({ status: name === "retry" ? "failed" : "succeeded", finishedAt: new Date() })
        .where(and(eq(heartbeatRuns.issueId, old.issueId), inArray(heartbeatRuns.status, ["running", "queued"])));
      await a.db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(eq(issues.id, old.issueId));
      const { status, saved } = await wake(route, more);
      if (!saved) { started[name] = [status, "no request"]; continue; }
      const run = await startRun(a, { companyId: w.oa, agentId: zoe.agentA, issueId: old.issueId, responsibleUserId: zoe.userA, keyUserId: zoe.userA,
        receiptId: saved.id, context: { wakeCommentIds: [old.commentId] } });
      started[name] = await codes(run);
    }
    const refused = ["origin_not_person", "origin_not_person"];
    expect(started).toEqual({ wakeup: refused, invoke: refused, retry: refused });
    expect([await zoe.saved(), (await inboundActs(zoe.linkB)).map((row) => row.actId)]).toEqual([before, kept]);
  }, 180_000);

  it("refuses an act in a turn into which anything but the person's own signed-in message was steered", async () => {
    const max = await linkedPerson("Max");
    const lost = await lostAct(max, "max-lost");
    const next = await max.change("max-new");
    const run = await max.message();
    const own = await writeAs(a, asPerson(max.userA), run.issueId);
    const byKey = await writeAs(a, await boardKeyOf(max.userA), run.issueId);
    const [peer] = await a.db.insert(issueComments).values({ companyId: w.oa, issueId: run.issueId, body: "From another agent",
      authorType: "agent", authorAgentId: w.saQ }).returning();
    const steer = async (...record: [messageId: string | null, status: string, acknowledged?: string]) => {
      await steers(run, ...record);
      return [await next.send(run), await lost.send(run)];
    };
    const refused = {
      key: await steer(byKey, "accepted"), pending: await steer(byKey, "pending"), agent: await steer(peer!.id, "accepted"),
      notFound: await steer(randomUUID(), "accepted"), unnamed: await steer(null, "accepted"), unrecorded: await steer(own, "accepted", byKey),
    };
    for (const [name, answers] of Object.entries(refused)) {
      expect(answers.map((res) => [res.status, res.body.code]), name).toEqual([[403, "origin_mixed"], [403, "origin_mixed"]]);
      expect(answers[0]!.body.error, name).toContain("arrived while this turn was running");
    }
    expect(await inboundActs(max.linkB)).toEqual([]);
    // A steer the run rejected never reached the turn, and the person's own steer counts as theirs.
    const [first] = await steer(byKey, "rejected");
    const [, again] = await steer(own, "accepted", own);
    expect([shapeOf(first!), again!.body.state]).toEqual([["settled", 200, null], "settled"]);
  }, 180_000);

  it("refuses an act in a turn in which a question was asked, or whose chat has a goal that was not complete before the run", async () => {
    const eve = await linkedPerson("Eve");
    const lost = await lostAct(eve, "eve-lost");
    const next = await eve.change("eve-new");
    const run = await eve.message();
    let step = 0;
    /** What the run's own events, and the chat's session, hold of requests and goals. */
    const turn = async (events: Array<[type: string, payload: Record<string, unknown>]>,
      session?: { status: string | null; action?: { at: Date; status: string } }) => {
      await a.db.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, run.runId));
      await a.db.delete(agentSessionGoalActions).where(eq(agentSessionGoalActions.companyId, w.oa));
      await a.db.delete(agentTaskSessions).where(eq(agentTaskSessions.taskKey, run.issueId));
      for (const [index, [eventType, payload]] of events.entries()) {
        await a.db.insert(heartbeatRunEvents).values({ companyId: w.oa, runId: run.runId, agentId: eve.agentA, seq: index + 1, eventType,
          payload: { prpEvent: { payload } } });
      }
      if (session) {
        const [row] = await a.db.insert(agentTaskSessions).values({ companyId: w.oa, agentId: eve.agentA, adapterType: "process", taskKey: run.issueId,
          goalJson: session.status ? { objective: "Change its model.", status: session.status } : null, goalStatus: session.status }).returning();
        if (session.action) {
          await a.db.insert(agentSessionGoalActions).values({ companyId: w.oa, sessionId: row!.id, requestId: randomUUID(), action: "clear",
            payloadJson: {}, status: session.action.status, createdAt: session.action.at });
        }
      }
    };
    const read = () => act(a, run, eve.linkA, { operation: "agent.model.read", idempotencyKey: `eve-read-${step += 1}` });
    const request = (requestKind?: string): [string, Record<string, unknown>] => ["runtime_request.created", { request: { requestKind } }];
    const goal = (status?: string, completedAt?: Date, type = "session.goal.snapshot"): [string, Record<string, unknown>] =>
      [type, { goal: { objective: "Change its model.", status, completedAt } }];
    const refusedBy = async (words: string) => {
      const answers = [await next.send(run), await lost.send(run)];
      return answers.every((res) => res.status === 403 && res.body.code === "origin_mixed") && answers[0]!.body.error.includes(words);
    };
    const refused: Record<string, boolean> = {};
    for (const kind of ["runtime", "user_input", "elicitation", "a kind of later", undefined]) {
      await turn([request("command_approval"), request(kind), ["runtime_request.resolved", {}]]);
      refused[`question: ${kind}`] = await refusedBy("A question was asked in this turn");
    }
    const before = new Date(Date.now() - 3_600_000);
    const [{ createdAt }] = await a.db.select({ createdAt: heartbeatRuns.createdAt }).from(heartbeatRuns).where(eq(heartbeatRuns.id, run.runId)) as [{ createdAt: Date }];
    const startSecond = new Date(Math.floor(createdAt.getTime() / 1000) * 1000);
    for (const [name, ...state] of [
      ["goal active", [], { status: "active" }], ["goal paused", [], { status: "paused" }],
      ["goal action still open", [], { status: "complete", action: { at: before, status: "pending" } }],
      ["goal action since the run started", [], { status: null, action: { at: new Date(), status: "completed" } }],
      ["goal active in the turn, complete now", [goal("active")], { status: "complete" }], ["goal of an unknown state", [goal()]],
      ["goal completed in the turn", [goal("complete", new Date(), "session.goal.updated")], { status: "complete" }],
      ["goal completed in the run's first second, given in whole seconds", [goal("complete", startSecond, "session.goal.updated")], { status: "complete" }],
      ["goal completed at an unknown time", [goal("complete", undefined, "session.goal.updated")], { status: "complete" }],
      ["goal cleared in the turn", [["session.goal.cleared", {}]], { status: null }],
    ] as Array<[string, ...Parameters<typeof turn>]>) {
      await turn(...state);
      refused[name] = await refusedBy("This chat's session has a goal");
    }
    // The chat had a session, whose row and goal went with a change of the agent's model; a later event made an empty row. Then
    // the run's own snapshot, which may be of a new session, does not help.
    const began = (sessionIdBefore: string | null) => a.db.update(heartbeatRuns).set({ sessionIdBefore }).where(eq(heartbeatRuns.id, run.runId));
    const noGoal: [string, Record<string, unknown>] = ["session.goal.snapshot", { goal: null }];
    await began("session-1");
    await turn([noGoal], { status: null });
    refused["session reset, known to the run"] = await refusedBy("This chat's session was reset since its last turn");
    await began(null);
    const [earlier] = await a.db.insert(heartbeatRuns).values({ companyId: w.oa, agentId: eve.agentA, status: "failed", runtimeMode: "native",
      invocationSource: "on_demand", issueId: run.issueId, createdAt: before, contextSnapshot: { issueId: run.issueId } }).returning();
    await turn([noGoal]);
    refused["session reset, after an earlier native run"] = await refusedBy("This chat's session was reset since its last turn");
    expect(Object.entries(refused).filter(([, value]) => !value)).toEqual([]);
    expect(await inboundActs(eve.linkB)).toEqual([]);
    // The first turn after a new session was asked for, and the first turn in a new chat.
    await a.db.update(heartbeatRuns).set({ contextSnapshot: { issueId: run.issueId, conversationSessionGeneration: 7 } }).where(eq(heartbeatRuns.id, earlier!.id));
    expect(shapeOf(await read())).toEqual(["settled", 200, null]);
    await a.db.delete(heartbeatRuns).where(eq(heartbeatRuns.id, earlier!.id));
    await turn([], { status: null });
    expect(shapeOf(await read())).toEqual(["settled", 200, null]);
    // A permission prompt takes only a decision, and a goal that was complete before the run steers nothing.
    await turn([...["command_approval", "file_approval", "permission_approval"].map(request), goal("complete", before),
      goal("complete", before, "session.goal.updated")],
      { status: "complete", action: { at: before, status: "completed" } });
    expect(shapeOf(await read())).toEqual(["settled", 200, null]);
    await turn([]);
    expect(shapeOf(await lost.send(run))).toEqual(["settled", 200, null]);
  }, 180_000);

  it("stops counting a waiting message when another kind of sign-in edits it or adds a file to it", async () => {
    const edit = (headers: Record<string, string>) => async (issueId: string, commentId: string) => {
      const { body: queue } = await request(a.origin).get(`/api/issues/${issueId}/queued-comments`).set(headers);
      const res = await request(a.origin).patch(`/api/issues/${issueId}/queued-comments/${commentId}`).set(headers)
        .send({ queueId: queue.queueId, revision: queue.revision, body: "Change its model." });
      expect(res.status, JSON.stringify(res.body)).toBe(200);
    };
    const file = (headers: Record<string, string>) => async (issueId: string, commentId: string) => {
      const res = await request(a.origin).post(`/api/companies/${w.oa}/issues/${issueId}/attachments`).set(headers)
        .field("issueCommentId", commentId).attach("file", Buffer.from("Change its model."), { filename: "note.txt", contentType: "text/plain" });
      expect(res.status, JSON.stringify(res.body)).toBe(201);
    };
    // A file can't be added to a comment of another company: that comment is not even found.
    const ada = await linkedPerson("Ada");
    const ownChat = await ada.message();
    const elsewhere = await company(a, "Cedar");
    const [foreignIssue] = await a.db.insert(issues).values({ companyId: elsewhere, title: "Another company's task" }).returning();
    const [foreignComment] = await a.db.insert(issueComments).values({ companyId: elsewhere, issueId: foreignIssue!.id, body: "Theirs." }).returning();
    const refused = await request(a.origin).post(`/api/companies/${w.oa}/issues/${ownChat.issueId}/attachments`).set(asPerson(ada.userA))
      .field("issueCommentId", foreignComment!.id).attach("file", Buffer.from("x"), { filename: "note.txt", contentType: "text/plain" });
    expect([refused.status, refused.body.error]).toEqual([404, "Issue comment not found"]);
    const outcomes: Record<string, unknown> = {};
    for (const [name, step] of [["edit", edit], ["file", file]] as const) {
      for (const by of ["signed in", "board key"] as const) {
        const who = await linkedPerson("Ira");
        const change = await who.change("after");
        const run = await who.message();
        const waiting = await writeAs(a, asPerson(who.userA), run.issueId);
        await step(by === "signed in" ? asPerson(who.userA) : await boardKeyOf(who.userA))(run.issueId, waiting);
        await steers(run, waiting);
        const res = await change.send(run);
        outcomes[`${name}, ${by}`] = res.body.code ?? res.body.state;
      }
    }
    expect(outcomes).toEqual({ "edit, signed in": "settled", "edit, board key": "origin_mixed", "file, signed in": "settled", "file, board key": "origin_mixed" });
  }, 240_000);

  it("shows nobody how the sender of a chat message signed in", async () => {
    const uma = await linkedPerson("Uma");
    const run = await uma.message();
    const chat = `/api/issues/${run.issueId}`;
    const sent = { body: "And its last run?", clientRequestId: randomUUID() };
    const person = asPerson(uma.userA);
    const answers = {
      send: await request(a.origin).post(`${chat}/comments`).set(person).send(sent),
      sendAgain: await request(a.origin).post(`${chat}/comments`).set(person).send(sent),
      list: await request(a.origin).get(`${chat}/comments`).set(person), recent: await request(a.origin).get(`${chat}/recent-comments`).set(person),
      one: await request(a.origin).get(`${chat}/comments/${run.commentId}`).set(person),
      firstLoad: await request(a.origin).get(`${chat}/chat-bootstrap`).set(person), waiting: await request(a.origin).get(`${chat}/queued-comments`).set(person),
      agentList: await request(a.origin).get(`${chat}/comments`).set(run.headers), agentOne: await request(a.origin).get(`${chat}/comments/${run.commentId}`).set(run.headers),
      agentWake: await request(a.origin).get(`${chat}/heartbeat-context`).query({ wakeCommentId: run.commentId }).set(run.headers),
    };
    for (const [name, res] of Object.entries(answers)) {
      expect(res.status, name).toBeLessThan(300);
      expect(JSON.stringify(res.body), name).toMatch(/other company's agent|its last run/);
      expect(JSON.stringify(res.body), name).not.toMatch(/sender_?credential/i);
    }
    const [saved] = await a.db.select().from(issueComments).where(eq(issueComments.id, answers.send.body.id));
    expect(saved!.senderCredential).toBe("session");
  }, 120_000);
});
