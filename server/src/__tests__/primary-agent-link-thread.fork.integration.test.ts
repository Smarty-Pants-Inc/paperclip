// test-budget:allow-standalone-db: one server with its own embedded database and 127.0.0.1 listener, read through its routes and through what a real heartbeat run hands its agent
//
// The thread of a person's primary agent link belongs to that person and their own agent in the company. One server
// holds two companies with one person in both, linked to each other. Everyone else reaches for the thread the way
// they would in use: signed in, with a key, as an agent, through an export. The thread is found by its id and by a word
// that no other row holds.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer, type IncomingMessage, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agentApiKeys, agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, instanceUserRoles, issueComments, issues,
  primaryAgentLinks, userCompanyPreferences, type Db,
} from "@paperclipai/db";
import { createApp } from "../app.js";
import { heartbeatService } from "../services/heartbeat.js";
import { readHeartbeatWakeComments } from "../services/heartbeat/run-preparation.js";
import { buildNativeSessionHandoff } from "../services/native-runtime/native-session-handoff.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const SESSION_HEADER = "x-test-session-user";
// A word no other row holds, so any answer carrying the thread's text is found by it.
const WORD = "Quillfeather";
const sha256 = (value: string) => createHash("sha256").update(value).digest("hex");

/** What one heartbeat run handed its agent over the HTTP adapter: the whole run context. */
type Delivered = { runId: string; agentId: string; context: Record<string, unknown>; answers: number[] };

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("who reads a person's primary agent link thread", () => {
  const previousEnv: Record<string, string | undefined> = {};
  let db: Db;
  let heartbeat: ReturnType<typeof heartbeatService>;
  let origin: string;
  let stopServer: () => Promise<void>;
  let receiver: Server;
  const deliveries: Delivered[] = [];
  const deliveryWaiters: Array<() => void> = [];
  let issueCounter = 0;

  async function startServer(receiverOrigin: string) {
    const env: Record<string, string> = {
      PAPERCLIP_PRIMARY_AGENT_LINKS_ALLOW_INSECURE_LOOPBACK: "true",
      PAPERCLIP_SECRETS_MASTER_KEY: randomBytes(32).toString("hex"),
      PAPERCLIP_HTTP_ADAPTER_PRIVATE_ENDPOINT_ALLOWLIST: receiverOrigin,
    };
    for (const [name, value] of Object.entries(env)) {
      previousEnv[name] = process.env[name];
      process.env[name] = value;
    }
    const database = await startEmbeddedPostgresTestDatabase("primary-agent-link-thread-", { localOnly: true });
    const created = createDb(database.connectionString);
    const directory = await mkdtemp(join(tmpdir(), "primary-agent-link-thread-"));
    const http: Server = createServer();
    http.listen(0, "127.0.0.1");
    await once(http, "listening");
    const port = (http.address() as AddressInfo).port;
    const serverOrigin = `http://127.0.0.1:${port}`;
    const app = await createApp(created, {
      uiMode: "none", serverPort: port, bindHost: "127.0.0.1", allowedHostnames: ["127.0.0.1"],
      deploymentMode: "authenticated", deploymentExposure: "private", authReady: true, companyDeletionEnabled: false,
      authPublicBaseUrl: serverOrigin, managedPluginAutoInstall: [], serverMetricsEnabled: false,
      storageService: createStorageService(createLocalDiskStorageProvider(directory)),
      decisionServiceOptions: { wakeOriginAgent: async () => null },
      resolveSession: async (req) => {
        const userId = req.header(SESSION_HEADER);
        return userId ? { session: { id: `session-${userId}`, userId }, user: { id: userId, name: "Made-up person", email: `${userId}@example.test` } } as never : null;
      },
    });
    await app.locals.bundledPluginsStartup;
    http.on("request", app);
    db = created;
    heartbeat = heartbeatService(created);
    origin = serverOrigin;
    stopServer = async () => {
      http.closeAllConnections();
      await new Promise<void>((resolve) => http.close(() => resolve()));
      await app.locals.paperclipShutdown?.();
      await heartbeat.drainActiveRunExecutions();
      await created.$client.end({ timeout: 5 });
      await database.cleanup();
      await rm(directory, { recursive: true, force: true });
    };
  }

  /** The run the HTTP adapter hands to `agentId` for the comment that holds `text`, waited for as an event with one deadline. */
  async function deliveryFor(agentId: string, text: string) {
    const deadline = Date.now() + 90_000;
    for (;;) {
      const found = deliveries.find((delivery) => delivery.agentId === agentId && JSON.stringify(delivery.context.paperclipWake ?? null).includes(text));
      if (found) return found;
      if (Date.now() > deadline) throw new Error("no heartbeat run reached the agent");
      await new Promise<void>((resolve) => {
        const timer = setTimeout(resolve, deadline - Date.now());
        deliveryWaiters.push(() => { clearTimeout(timer); resolve(); });
      });
    }
  }

  // ---- Made-up people, companies and agents, written as the product's own sign-up and hiring would leave them ----

  async function person(label: string) {
    const id = `${label}-${randomUUID().slice(0, 8)}`;
    await db.insert(authUsers).values({ id, name: label, email: `${id}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    return id;
  }

  async function company(name: string) {
    const id = randomUUID();
    await db.insert(companies).values({ id, name, issuePrefix: `R${id.replaceAll("-", "").slice(0, 7).toUpperCase()}` });
    return id;
  }

  async function member(companyId: string, userId: string, role: "owner" | "operator" = "operator") {
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: role, status: "active" });
  }

  async function agent(companyId: string, name: string, primaryFor: string[] = [], adapter?: { url: string }) {
    const id = randomUUID();
    await db.insert(agents).values({ id, companyId, name, role: "engineer", status: "idle",
      ...(adapter
        ? { adapterType: "http", adapterConfig: { url: adapter.url }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } }
        : { adapterType: "process", runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } } }) });
    for (const userId of primaryFor) {
      await db.insert(userCompanyPreferences).values({ companyId, userId, primaryAgentId: id, primaryAgentInitialized: true })
        .onConflictDoUpdate({ target: [userCompanyPreferences.companyId, userCompanyPreferences.userId], set: { primaryAgentId: id } });
    }
    return id;
  }

  /** The agent's own key, issued for the person it works for. */
  async function agentKey(companyId: string, agentId: string, responsibleUserId: string) {
    const token = `agent-${randomUUID()}`;
    await db.insert(agentApiKeys).values({ companyId, agentId, name: "Run key", responsibleUserId, keyHash: sha256(token) });
    return { authorization: `Bearer ${token}` };
  }

  /** A live run of the agent, bound to one task it owns, as the heartbeat leaves it when the run starts. */
  async function liveRun(input: {
    companyId: string; agentId: string; responsibleUserId: string;
    task?: { visibility?: "open" | "private"; responsibleUserId?: string; projectId?: string; channelId?: string; privacyParentIssueId?: string;
      existingIssueId?: string };
  }) {
    const runId = randomUUID();
    const issueId = input.task?.existingIssueId ?? randomUUID();
    issueCounter += 1;
    if (!input.task?.existingIssueId) await db.insert(issues).values({ id: issueId, companyId: input.companyId, issueNumber: 1000 + issueCounter,
      identifier: `RUN-${issueCounter}-${issueId.slice(0, 6)}`, title: "Ask the other company", status: "in_progress",
      workMode: "standard", assigneeAgentId: input.agentId, visibility: input.task?.visibility ?? "open",
      responsibleUserId: input.task?.responsibleUserId ?? input.responsibleUserId, projectId: input.task?.projectId ?? null,
      channelId: input.task?.channelId ?? null, privacyParentIssueId: input.task?.privacyParentIssueId ?? null });
    await db.insert(heartbeatRuns).values({ id: runId, companyId: input.companyId, agentId: input.agentId, status: "running",
      responsibleUserId: input.responsibleUserId, invocationSource: "assignment", triggerDetail: "system", issueId,
      contextSnapshot: { issueId } });
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    const key = await agentKey(input.companyId, input.agentId, input.responsibleUserId);
    return { runId, issueId, headers: { ...key, "x-paperclip-run-id": runId } };
  }

  /** The run ends, as the heartbeat leaves a finished run and its task. */
  async function finish(run: { runId: string; issueId: string }) {
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run.runId));
    await db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(and(eq(issues.id, run.issueId), eq(issues.executionRunId, run.runId)));
  }

  const asPerson = (userId: string) => ({ [SESSION_HEADER]: userId, origin: "http://localhost:3100" });

  async function makeLink(admin: string, companyId: string, userId: string, peer: { companyId: string; userId: string; companyName: string }) {
    const res = await request(origin).post(`/api/companies/${companyId}/primary-agent-links`).set(asPerson(admin))
      .send({ userId, peer: { ...peer, server: origin }, checkedAt: new Date(Date.now() - 60_000).toISOString() });
    expect(res.status, JSON.stringify(res.body)).toBe(201);
    return res.body.link.id as string;
  }

  const send = (run: { headers: Record<string, string> }, linkId: string, body: string) =>
    request(origin).post(`/api/agents/me/primary-agent-links/${linkId}/messages`).set(run.headers).send({ body, idempotencyKey: randomUUID() });

  async function threadOf(linkId: string) {
    const [half] = await db.select().from(primaryAgentLinks).where(eq(primaryAgentLinks.id, linkId));
    return half?.threadIssueId ?? null;
  }

  // ---- The world: Ada in Alder Labs and Aspen Studio, linked; Olu owns Aspen; Ivy is an instance admin and a member ----
  const w = {} as {
    admin: string; olu: string; ivy: string; ada: string; ben: string; cy: string;
    a1: string; a2: string;
    adaA1: string; adaA2: string; oluA2: string; ivyA2: string; benA2: string; workerA2: string;
    linkA1: string; linkA2: string;
    thread: string; threadRun: string; firstText: string;
  };

  beforeAll(async () => {
    receiver = createServer(async (req: IncomingMessage, res) => {
      const chunks: Buffer[] = [];
      for await (const chunk of req) chunks.push(chunk as Buffer);
      const { runId, agentId, context } = JSON.parse(Buffer.concat(chunks).toString("utf8")) as Delivered;
      if (!context.issueId) {
        deliveries.push({ runId, agentId, context, answers: [] });
        res.writeHead(200, { "content-type": "application/json" }).end("{}");
        for (const wake of deliveryWaiters.splice(0)) wake();
        return;
      }
      // The agent answers in the task it was woken for and finishes it, with its own key, as an agent does in its run.
      const task = `/api/issues/${String(context.issueId)}`;
      const headers = { ...await agentKey(w.a2, agentId, w.ada), "x-paperclip-run-id": runId };
      const said = await request(origin).post(`${task}/comments`).set(headers).send({ body: `${WORD} bookings: two this week.` });
      const done = await request(origin).patch(task).set(headers).send({ status: "done" });
      deliveries.push({ runId, agentId, context, answers: [said.status, done.status] });
      res.writeHead(200, { "content-type": "application/json" }).end("{}");
      for (const wake of deliveryWaiters.splice(0)) wake();
    });
    receiver.listen(0, "127.0.0.1");
    await once(receiver, "listening");
    const receiverOrigin = `http://127.0.0.1:${(receiver.address() as AddressInfo).port}`;
    await startServer(receiverOrigin);

    w.admin = await person("admin");
    await db.insert(instanceUserRoles).values({ userId: w.admin, role: "instance_admin" });
    const guard = await request(origin).patch("/api/instance/settings/experimental").set(asPerson(w.admin)).send({ enablePrimaryAgentLinks: true });
    expect(guard.status, JSON.stringify(guard.body)).toBe(200);
    w.a1 = await company("Alder Labs");
    w.a2 = await company("Aspen Studio");
    w.olu = await person("olu");
    w.ivy = await person("ivy");
    w.ada = await person("ada");
    w.ben = await person("ben");
    w.cy = await person("cy");
    await db.insert(instanceUserRoles).values({ userId: w.ivy, role: "instance_admin" });
    await member(w.a1, w.olu, "owner");
    await member(w.a2, w.olu, "owner");
    for (const userId of [w.ada, w.ben, w.cy]) await member(w.a1, userId);
    for (const userId of [w.ada, w.ben, w.ivy]) await member(w.a2, userId);
    w.adaA1 = await agent(w.a1, "Ada's primary agent", [w.ada]);
    // Ada's primary agent in Aspen is a real HTTP agent: each run it is woken for is handed to the receiver.
    w.adaA2 = await agent(w.a2, "Ada's primary agent in Aspen", [w.ada], { url: receiverOrigin });
    w.oluA2 = await agent(w.a2, "Olu's primary agent", [w.olu]);
    w.ivyA2 = await agent(w.a2, "Ivy's primary agent", [w.ivy]);
    w.benA2 = await agent(w.a2, "Ben's primary agent", [w.ben]);
    w.workerA2 = await agent(w.a2, "Worker");
    w.linkA1 = await makeLink(w.admin, w.a1, w.ada, { companyId: w.a2, userId: w.ada, companyName: "Aspen Studio" });
    w.linkA2 = await makeLink(w.admin, w.a2, w.ada, { companyId: w.a1, userId: w.ada, companyName: "Alder Labs" });

    // The first message, from a public task in Alder Labs, opens Ada's thread in Aspen Studio and wakes her primary agent there.
    const run = await liveRun({ companyId: w.a1, agentId: w.adaA1, responsibleUserId: w.ada });
    w.firstText = `${WORD}: please list the open studio bookings.`;
    const first = await send(run, w.linkA1, w.firstText);
    expect(first.status, JSON.stringify(first.body)).toBe(201);
    expect(first.body.state).toBe("delivered");
    w.thread = (await threadOf(w.linkA2))!;
    expect(w.thread).toBeTruthy();
    const woken = await deliveryFor(w.adaA2, w.firstText);
    w.threadRun = woken.runId;
    await heartbeat.drainActiveRunExecutions();
    expect(woken.answers).toEqual([201, 200]);
  }, 300_000);

  afterAll(async () => {
    await stopServer?.();
    receiver?.closeAllConnections();
    await new Promise<void>((resolve) => receiver ? receiver.close(() => resolve()) : resolve());
    for (const [name, value] of Object.entries(previousEnv)) {
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    }
  }, 120_000);

  /** What the history that opens a fresh session holds, entry by entry. */
  const history = (delivery: Delivered) => {
    const text = String(delivery.context.paperclipFreshSessionHandoffMarkdown ?? "");
    return (JSON.parse(text.split("\n").at(-1)!) as { entries: Array<{ id?: string; kind: string; author?: string; body: string }> }).entries;
  };

  it("opens a fresh session with a link message named as one, and with nobody's words but the person's own as their request", async () => {
    const alder = await liveRun({ companyId: w.a1, agentId: w.adaA1, responsibleUserId: w.ada });
    const second = `${WORD}: and the ones for next week, please.`;
    expect((await send(alder, w.linkA1, second)).body.state).toBe("delivered");
    // Ada has written nothing in the thread yet: what stands there came from her other agent and from this one.
    const before = history(await deliveryFor(w.adaA2, second));
    expect(before.filter((entry) => entry.body === w.firstText).map(({ kind, author }) => [kind, author])).toEqual([["message", "primary_agent_link"]]);
    expect(before.filter((entry) => entry.kind === "original_request" || entry.author === "user")).toEqual([]);
    await heartbeat.drainActiveRunExecutions();

    const words = "Only the bookings of the large studio, please.";
    const written = await request(origin).post(`/api/issues/${w.thread}/comments`).set(asPerson(w.ada)).send({ body: words, reopen: true });
    expect(written.status, JSON.stringify(written.body)).toBe(201);
    await deliveryFor(w.adaA2, words);
    await heartbeat.drainActiveRunExecutions();
    const third = `${WORD}: thank you, one more question.`;
    expect((await send(alder, w.linkA1, third)).body.state).toBe("delivered");
    const after = history(await deliveryFor(w.adaA2, third));
    expect(after.filter((entry) => entry.kind === "original_request").map(({ body, author }) => [body, author])).toEqual([[words, "user"]]);
    expect(after.filter((entry) => [w.firstText, second].includes(entry.body)).map((entry) => entry.author)).toEqual(["primary_agent_link", "primary_agent_link"]);
    expect(after.filter((entry) => entry.author === "user").map((entry) => entry.body)).toEqual([words]);
    await heartbeat.drainActiveRunExecutions();
    await finish(alder);
  }, 150_000);

  it("keeps an email as the original request of its ordinary task, although no user wrote it there", async () => {
    const issueId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId: w.a2, issueNumber: 900, identifier: `MAIL-${issueId.slice(0, 6)}`, title: "Question by email", status: "todo", assigneeAgentId: w.adaA2, responsibleUserId: w.ada });
    // As the email channel keeps a message that came in: a line of the system, with no author.
    const email = "**Email from guest@example.test**\n\nMay we have the small studio on Friday?";
    await db.insert(issueComments).values({ companyId: w.a2, issueId, authorType: "system", body: email, createdAt: new Date(Date.now() - 60_000) });
    await db.insert(issueComments).values({ companyId: w.a2, issueId, authorType: "user", authorUserId: w.ada, body: "Please answer them.", createdAt: new Date(Date.now() - 30_000) });
    const text = await buildNativeSessionHandoff({ db, companyId: w.a2, issueId, agentId: w.adaA2, before: new Date() });
    const entries = (JSON.parse(text!.split("\n").at(-1)!) as { entries: Array<{ kind: string; body: string }> }).entries;
    expect(entries.map(({ kind, body }) => [kind, body])).toEqual([["original_request", email], ["message", "Please answer them."]]);
  }, 60_000);

  it("puts the words of a link thread into no run but that thread's own, of the agent that is its person's primary agent now", async () => {
    const receiverOrigin = `http://127.0.0.1:${(receiver.address() as AddressInfo).port}`;
    const [message] = await db.select().from(issueComments).where(and(eq(issueComments.issueId, w.thread), eq(issueComments.body, w.firstText)));
    const task = await liveRun({ companyId: w.a2, agentId: w.workerA2, responsibleUserId: w.ben });
    const [ordinary] = await db.insert(issueComments).values({ companyId: w.a2, issueId: task.issueId, authorType: "user", authorUserId: w.ben,
      body: "The paint for the hall is here." }).returning();
    // Somebody wakes an agent with the comment's id, and names its task or none.
    const wokenWith = async (person: string, agentId: string, comment: { id: string; body: string }, issueId?: string) => {
      const commentId = comment.id;
      const wake = await request(origin).post(`/api/agents/${agentId}/wakeup`).set(asPerson(person)).send({ payload: { commentId, ...(issueId ? { issueId } : {}) } });
      expect(wake.status, JSON.stringify(wake.body)).toBe(202);
      await heartbeat.drainActiveRunExecutions();
      const [kept] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, wake.body.id));
      const context = kept!.contextSnapshot as Record<string, unknown>;
      expect([context.issueId ?? null, context.wakeCommentId]).toEqual([issueId ?? null, commentId]);
      // The run's saved context, which holds the prompt built for the agent; the run as that person opens it; and what the agent was
      // handed. Today a run without a task that names a comment is ended after its preparation, before its agent starts.
      const run = await request(origin).get(`/api/heartbeat-runs/${wake.body.id}`).set(asPerson(person));
      const handed = deliveries.find((delivery) => delivery.runId === wake.body.id)?.context ?? null;
      const holds = (value: unknown) => JSON.stringify(value ?? null).includes(comment.body);
      return { saved: holds(context), opened: run.status === 200 && holds(run.body), handed: holds(handed), wake: holds(context.paperclipWake) };
    };
    const nowhere = { saved: false, opened: false, handed: false, wake: false };
    const bens = await agent(w.a2, "Ben's helper", [], { url: receiverOrigin });
    expect(await wokenWith(w.ben, bens, ordinary!)).toMatchObject({ saved: true, opened: true });
    expect.soft(await wokenWith(w.ben, bens, message!)).toEqual(nowhere);
    // An instance admin may wake Ada's own agent. A run without a task is open to the company, so the words are not in it either.
    expect.soft(await wokenWith(w.ivy, w.adaA2, message!)).toEqual(nowhere);
    // In the thread itself Ada's agent gets them, and Ada may open that run.
    await db.update(issues).set({ status: "todo" }).where(eq(issues.id, w.thread));
    const [written] = await db.insert(issueComments).values({ companyId: w.a2, issueId: w.thread, authorType: "user", authorUserId: w.ada,
      body: "Which day suits the painters?" }).returning();
    const asked = written!;
    expect(await wokenWith(w.ada, w.adaA2, asked, w.thread)).toEqual({ saved: true, opened: true, handed: true, wake: true });

    // Still the thread's assignee, but Ada's primary agent no more: the comment is not loaded for it. (Replacing an agent through
    // the product also takes the thread from it at once.)
    const loaded = async () => (await readHeartbeatWakeComments(db, w.a2, w.thread, [asked.id], w.adaA2)).map((comment) => comment.body);
    const primary = (agentId: string) => db.update(userCompanyPreferences).set({ primaryAgentId: agentId })
      .where(and(eq(userCompanyPreferences.companyId, w.a2), eq(userCompanyPreferences.userId, w.ada)));
    expect(await loaded()).toEqual([asked.body]);
    await primary(await agent(w.a2, "Ada's next primary agent"));
    try { expect(await loaded()).toEqual([]); } finally { await primary(w.adaA2); }
    await finish(task);
  }, 150_000);
});
