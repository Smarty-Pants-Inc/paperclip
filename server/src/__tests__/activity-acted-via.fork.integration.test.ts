// test-budget:allow-standalone-db: one server with its own embedded database and a 127.0.0.1 listener, talking real HTTP
//
// A person's change that reaches the server through one of their API keys, or through an assistant they connected
// (the public MCP connection), names the key or the assistant on each activity row written as that person. A change
// in a signed-in session names nothing, and a row another actor writes during the same request is left as it is.
// Everything is driven through the server's own routes: a made-up person signs in, makes a key, connects an
// assistant through the OAuth flow, and writes with each; the rows are read back from the activity routes. The
// origin is each row's top-level `actedVia`, which only the server writes; a `details.actedVia` is never an origin.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import request from "supertest";
import { WebSocket } from "ws";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, instanceUserRoles, issues, principalPermissionGrants, toolApplications, toolCallEvents, toolConnections, type Db } from "@paperclipai/db";
import { createApp } from "../app.js";
import { setupLiveEventsWebSocketServer } from "../realtime/live-events-ws.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const SESSION_HEADER = "x-test-session-user";
const KEY_NAME = "Example Helper on Test";
const SECOND_KEY_NAME = "Example Second Helper";
const CLIENT_NAME = "Example Client";
const REDIRECT_URI = "https://client.example.test/callback";

type ActivityRow = {
  id: string; actorType: string; actorId: string; action: string; entityId: string; createdAt: string; details: Record<string, unknown> | null;
  actedVia?: Record<string, unknown> | null;
};

/**
 * What an assertion message may say about a response: its status and the server's error code, never its body. A
 * response can hold a key's or an access token's secret, and an assertion message is printed and kept in logs.
 */
function failure(res: { status: number; body?: unknown }): string {
  const body = res.body && typeof res.body === "object" ? (res.body as Record<string, unknown>) : {};
  const error = body.error && typeof body.error === "object" ? (body.error as Record<string, unknown>).code : body.error;
  const code = [body.code, error].find((value) => typeof value === "string" || typeof value === "number");
  return `status ${res.status}${code === undefined ? "" : ` code ${String(code).slice(0, 80)}`}`;
}

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("each activity row names the key or the assistant a person acted through", () => {
  const previousEnv: Record<string, string | undefined> = {};
  let db: Db;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let directory: string;
  let http: Server;
  let sockets: ReturnType<typeof setupLiveEventsWebSocketServer>;
  let app: Awaited<ReturnType<typeof createApp>>;
  let origin: string;
  const names = new Map<string, string>();
  let counter = 0;

  beforeAll(async () => {
    for (const [name, value] of Object.entries({ PAPERCLIP_SECRETS_MASTER_KEY: randomBytes(32).toString("hex") })) {
      previousEnv[name] = process.env[name];
      process.env[name] = value;
    }
    database = await startEmbeddedPostgresTestDatabase("activity-acted-via-", { localOnly: true });
    db = createDb(database.connectionString);
    directory = await mkdtemp(join(tmpdir(), "activity-acted-via-"));
    http = createServer();
    http.listen(0, "127.0.0.1");
    await once(http, "listening");
    const port = (http.address() as AddressInfo).port;
    origin = `http://127.0.0.1:${port}`;
    app = await createApp(db, {
      uiMode: "none", serverPort: port, bindHost: "127.0.0.1", allowedHostnames: ["127.0.0.1"],
      deploymentMode: "authenticated", deploymentExposure: "private", authReady: true, companyDeletionEnabled: false,
      authPublicBaseUrl: origin, serverMetricsEnabled: false,
      // Self-hosted, with empty test-only plugin directories so the subscriber can be installed locally.
      localPluginDir: join(directory, "plugins"), bundledPluginCatalogRoot: join(directory, "catalog"),
      storageService: createStorageService(createLocalDiskStorageProvider(directory)),
      decisionServiceOptions: { wakeOriginAgent: async () => null },
      resolveSession: async (req) => {
        const userId = req.header(SESSION_HEADER);
        return userId ? { session: { id: `session-${userId}`, userId }, user: { id: userId, name: names.get(userId) ?? "Made-up person", email: `${userId}@example.test` } } as never : null;
      },
    } as Parameters<typeof createApp>[1]);
    await app.locals.bundledPluginsStartup;
    http.on("request", app);
    // The company's live events, on the same listener, as the server serves them to a signed-in browser.
    sockets = setupLiveEventsWebSocketServer(http, db, {
      deploymentMode: "authenticated", allowedHostnames: ["127.0.0.1"],
      resolveSessionFromHeaders: async (headers) => {
        const userId = headers.get(SESSION_HEADER);
        return userId ? { session: { id: `session-${userId}`, userId }, user: { id: userId, name: names.get(userId) ?? "Made-up person", email: `${userId}@example.test` } } as never : null;
      },
    });
  }, 240_000);

  afterAll(async () => {
    for (const client of sockets?.clients ?? []) client.terminate();
    if (http) {
      http.closeAllConnections();
      await new Promise<void>((resolve) => http.close(() => resolve()));
    }
    await app?.locals.paperclipShutdown?.();
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
    if (directory) await rm(directory, { recursive: true, force: true });
    for (const [name, value] of Object.entries(previousEnv)) {
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    }
  }, 120_000);

  // ---- A made-up person in a made-up company ----

  async function setup() {
    const userId = `ada-${randomUUID().slice(0, 8)}`;
    names.set(userId, "Ada Example");
    await db.insert(authUsers).values({ id: userId, name: "Ada Example", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Acorn Example", issuePrefix: `A${companyId.replaceAll("-", "").slice(0, 7).toUpperCase()}` });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner", status: "active" });
    return { userId, companyId };
  }

  /** An agent whose one run slot an earlier run holds, so a wake queues its run and no adapter starts. */
  async function busyAgent(companyId: string) {
    const id = randomUUID();
    await db.insert(agents).values({ id, companyId, name: "Example Worker", role: "engineer", status: "idle", adapterType: "process", adapterConfig: {},
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } } });
    await db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: id, membershipRole: "member", status: "active" })
      .onConflictDoNothing();
    const slotTask = randomUUID();
    counter += 1;
    await db.insert(issues).values({ id: slotTask, companyId, issueNumber: 9000 + counter, identifier: `SLOT-${counter}`, title: "Earlier work",
      status: "in_progress", workMode: "standard", assigneeAgentId: id });
    const slotRun = randomUUID();
    await db.insert(heartbeatRuns).values({ id: slotRun, companyId, agentId: id, status: "running", invocationSource: "assignment",
      issueId: slotTask, startedAt: new Date(), contextSnapshot: { issueId: slotTask } });
    await db.update(issues).set({ executionRunId: slotRun, checkoutRunId: slotRun }).where(eq(issues.id, slotTask));
    return id;
  }

  const asPerson = (userId: string) => ({ [SESSION_HEADER]: userId, origin });
  const withKey = (token: string) => ({ authorization: `Bearer ${token}` });

  /** The person makes a named API key in a signed-in session, through the key route. */
  async function makeKey(userId: string, companyId: string, name = KEY_NAME) {
    const res = await request(origin).post("/api/board-api-keys").set(asPerson(userId)).send({ name, companyId });
    expect(res.status, failure(res)).toBe(201);
    expect(typeof res.body.token).toBe("string");
    return { keyId: res.body.id as string, token: res.body.token as string };
  }

  /** The person connects an assistant through the OAuth flow: registration, authorization, consent and token exchange. */
  async function connectAssistant(userId: string, companyId: string) {
    const registered = await request(origin).post("/mcp/oauth/register").send({ client_name: CLIENT_NAME, redirect_uris: [REDIRECT_URI] });
    expect(registered.status, failure(registered)).toBe(201);
    const clientId = registered.body.client_id as string;
    const verifier = randomBytes(32).toString("base64url");
    const challenge = createHash("sha256").update(verifier).digest("base64url");
    const resource = `${origin}/mcp/paperclip`;
    const authorize = await request(origin).get("/mcp/oauth/authorize").query({
      client_id: clientId, redirect_uri: REDIRECT_URI, resource, scope: "paperclip:read paperclip:write", state: "example-state",
      response_type: "code", code_challenge: challenge, code_challenge_method: "S256",
    });
    expect(authorize.status, failure(authorize)).toBe(303);
    const requestId = String(authorize.headers.location).split("/").at(-1)!;
    const consent = await request(origin).post(`/api/mcp/requests/${requestId}/consent`).set(asPerson(userId))
      .send({ decision: "approve", companyId, allowWrites: true });
    expect(consent.status, failure(consent)).toBe(200);
    const code = new URL(consent.body.redirectUrl).searchParams.get("code")!;
    const tokens = await request(origin).post("/mcp/oauth/token").type("form").send({
      grant_type: "authorization_code", client_id: clientId, redirect_uri: REDIRECT_URI, resource, code, code_verifier: verifier,
    });
    expect(tokens.status, failure(tokens)).toBe(200);
    const connections = await request(origin).get("/api/mcp/connections").set(asPerson(userId));
    expect(connections.status, failure(connections)).toBe(200);
    const list = (Array.isArray(connections.body) ? connections.body : connections.body.connections) as Array<{ id: string; clientId?: string }>;
    expect(list).toHaveLength(1);
    return { clientId, grantId: list[0]!.id, accessToken: tokens.body.access_token as string };
  }

  /** One tool call over the assistant connection's MCP endpoint. */
  async function callTool(accessToken: string, name: string, args: Record<string, unknown>) {
    const res = await request(origin).post("/mcp/paperclip")
      .set({ authorization: `Bearer ${accessToken}`, "mcp-protocol-version": "2026-07-28", "mcp-method": "tools/call", "mcp-name": name })
      .send({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name, arguments: args,
        _meta: { "io.modelcontextprotocol/protocolVersion": "2026-07-28", "io.modelcontextprotocol/clientCapabilities": {} } } });
    expect(res.status, failure(res)).toBe(200);
    expect(res.body.result?.isError, failure(res)).toBe(false);
    return res.body.result.structuredContent as Record<string, unknown>;
  }

  async function companyActivity(userId: string, companyId: string): Promise<ActivityRow[]> {
    const res = await request(origin).get(`/api/companies/${companyId}/activity`).query({ limit: 200 }).set(asPerson(userId));
    expect(res.status, failure(res)).toBe(200);
    return res.body as ActivityRow[];
  }

  async function taskActivity(userId: string, issueId: string): Promise<ActivityRow[]> {
    const res = await request(origin).get(`/api/issues/${issueId}/activity`).set(asPerson(userId));
    expect(res.status, failure(res)).toBe(200);
    return res.body as ActivityRow[];
  }

  /** The origin a row's readers are shown: its top-level `actedVia`, as the route returns it (a missing field stays missing). */
  const actedVia = (row: ActivityRow | undefined) => (row ? row.actedVia : null);

  it("names the key on each row its person writes with it: a task, a comment and an attachment", async () => {
    const { userId, companyId } = await setup();
    const { keyId, token } = await makeKey(userId, companyId);
    const created = await request(origin).post(`/api/companies/${companyId}/issues`).set(withKey(token))
      .send({ title: "Write the example report", status: "todo" });
    expect(created.status, failure(created)).toBe(201);
    const issueId = created.body.id as string;
    const commented = await request(origin).post(`/api/issues/${issueId}/comments`).set(withKey(token)).send({ body: "First draft is ready." });
    expect(commented.status, failure(commented)).toBe(201);
    const uploaded = await request(origin).post(`/api/companies/${companyId}/issues/${issueId}/attachments`).set(withKey(token))
      .attach("file", Buffer.from("example notes\n"), { filename: "notes.txt", contentType: "text/plain" });
    expect(uploaded.status, failure(uploaded)).toBe(201);

    const expected = { kind: "user_key", keyId, keyName: KEY_NAME };
    const fromCompany = await companyActivity(userId, companyId);
    const fromTask = await taskActivity(userId, issueId);
    for (const action of ["issue.created", "issue.comment_added", "issue.attachment_added"]) {
      const companyRow = fromCompany.find((row) => row.action === action && row.actorId === userId);
      const taskRow = fromTask.find((row) => row.action === action && row.actorId === userId);
      expect(companyRow, action).toBeTruthy();
      expect(taskRow, action).toBeTruthy();
      expect({ action, actedVia: actedVia(companyRow) }).toEqual({ action, actedVia: expected });
      expect({ action, actedVia: actedVia(taskRow) }).toEqual({ action, actedVia: expected });
    }
  });

  it("names nothing on a row the same person writes in a signed-in session", async () => {
    const { userId, companyId } = await setup();
    await makeKey(userId, companyId);
    const created = await request(origin).post(`/api/companies/${companyId}/issues`).set(asPerson(userId))
      .send({ title: "Plan the example week", status: "todo" });
    expect(created.status, failure(created)).toBe(201);
    const issueId = created.body.id as string;
    const commented = await request(origin).post(`/api/issues/${issueId}/comments`).set(asPerson(userId)).send({ body: "Noted." });
    expect(commented.status, failure(commented)).toBe(201);
    const rows = (await taskActivity(userId, issueId)).filter((row) => row.actorId === userId);
    expect(rows.map((row) => row.action)).toEqual(expect.arrayContaining(["issue.created", "issue.comment_added"]));
    expect(rows.map((row) => [row.action, actedVia(row)])).toEqual(rows.map((row) => [row.action, null]));
  });

  it("does not let a caller supply the field in a signed-in session", async () => {
    const { userId, companyId } = await setup();
    const posted = await request(origin).post(`/api/companies/${companyId}/activity`).set(asPerson(userId)).send({
      actorType: "user", actorId: userId, action: "example.noted", entityType: "company", entityId: companyId,
      details: { note: "kept", actedVia: { kind: "user_key", keyId: randomUUID(), keyName: "Not a real key" } },
    });
    expect(posted.status, failure(posted)).toBe(201);
    const row = (await companyActivity(userId, companyId)).find((entry) => entry.action === "example.noted");
    expect(row?.details).toEqual({ note: "kept" });
  });

  it("names the assistant, its grant and its registered name on a row its person writes through it", async () => {
    const { userId, companyId } = await setup();
    const created = await request(origin).post(`/api/companies/${companyId}/issues`).set(asPerson(userId))
      .send({ title: "Review the example plan", status: "todo" });
    expect(created.status, failure(created)).toBe(201);
    const issueId = created.body.id as string;
    const { clientId, grantId, accessToken } = await connectAssistant(userId, companyId);
    const result = await callTool(accessToken, "paperclip_add_comment", { companyId, taskId: issueId, requestId: randomUUID(), body: "Looks good from here." });
    const commentId = (result.comment as { id: string }).id;

    const expected = { kind: "assistant_grant", grantId, clientId, clientName: CLIENT_NAME };
    const fromTask = (await taskActivity(userId, issueId)).find((row) => row.action === "issue.comment_added" && row.details?.commentId === commentId);
    const fromCompany = (await companyActivity(userId, companyId)).find((row) => row.action === "issue.comment_added" && row.details?.commentId === commentId);
    expect(fromTask?.actorId).toBe(userId);
    expect(actedVia(fromTask)).toEqual(expected);
    expect(actedVia(fromCompany)).toEqual(expected);
    // The task's creation in the person's own session names nothing.
    const createdRow = (await taskActivity(userId, issueId)).find((row) => row.action === "issue.created");
    expect(actedVia(createdRow)).toBeNull();
  });

  /** The person's signed-in browser, listening to the company's live events. */
  async function liveEvents(userId: string, companyId: string) {
    const socket = new WebSocket(`ws://127.0.0.1:${(http.address() as AddressInfo).port}/api/companies/${companyId}/events/ws`,
      { headers: { [SESSION_HEADER]: userId, origin } });
    const received: Array<{ type: string; payload: Record<string, unknown> }> = [];
    const waiters: Array<() => void> = [];
    socket.on("message", (bytes) => {
      received.push(JSON.parse(bytes.toString()));
      for (const wake of waiters.splice(0)) wake();
    });
    await once(socket, "open");
    /** The first activity event with this action; waits for it when it has not arrived yet. */
    async function activity(action: string) {
      for (;;) {
        const event = received.find((entry) => entry.type === "activity.logged" && entry.payload.action === action);
        if (event) return event.payload as { actorType: string; actorId: string; action: string };
        await new Promise<void>((resolve) => waiters.push(resolve));
      }
    }
    return { activity, close: () => socket.terminate() };
  }

  it("leaves a row another actor writes in work the key's request starts as it is", async () => {
    const { userId, companyId } = await setup();
    const agentId = await busyAgent(companyId);
    const blocker = await request(origin).post(`/api/companies/${companyId}/issues`).set(asPerson(userId))
      .send({ title: "Gather the example inputs", status: "todo" });
    expect(blocker.status, failure(blocker)).toBe(201);
    const dependent = await request(origin).post(`/api/companies/${companyId}/issues`).set(asPerson(userId))
      .send({ title: "Use the example inputs", status: "todo", assigneeAgentId: agentId, blockedByIssueIds: [blocker.body.id] });
    expect(dependent.status, failure(dependent)).toBe(201);
    const { keyId, token } = await makeKey(userId, companyId);
    const live = await liveEvents(userId, companyId);
    try {
      // With the key, the person finishes the blocker; the server then wakes the dependent task's agent and records
      // that wake as itself, in work this request started.
      const done = await request(origin).patch(`/api/issues/${blocker.body.id}`).set(withKey(token)).send({ status: "done" });
      expect(done.status, failure(done)).toBe(200);
      const expected = { kind: "user_key", keyId, keyName: KEY_NAME };
      // The browser's live event says the system wrote that row; the row itself is read back from the activity route.
      const wakeLive = await live.activity("issue.blockers_resolved_wake_emitted");
      expect(wakeLive.actorType).toBe("system");

      const rows = await companyActivity(userId, companyId);
      const updated = rows.find((row) => row.action === "issue.updated" && row.entityId === blocker.body.id);
      const wake = rows.find((row) => row.action === "issue.blockers_resolved_wake_emitted");
      expect([updated?.actorType, actedVia(updated)]).toEqual(["user", expected]);
      expect([wake?.actorType, actedVia(wake)]).toEqual(["system", null]);
      // Every row that names the key is the person's own.
      const stamped = rows.filter((row) => actedVia(row) !== null);
      expect(stamped.map((row) => [row.actorType, row.actorId])).toEqual(stamped.map(() => ["user", userId]));
    } finally {
      live.close();
    }
  });

  // ---- Writes that overlap: the company's comment group commit writes many requests' comments in one transaction ----

  /** A chat comment as a script sends it (`text`): the server writes it through the company's comment group commit. */
  const chatComment = (issueId: string, headers: Record<string, string>, text: string) =>
    request(origin).post(`/api/issues/${issueId}/comments`).set(headers).send({ text });

  /**
   * Holds the task's row lock in a transaction of its own while `start` sends its writes. The first write the server
   * queues starts the company's group commit, which then waits on this lock; the writes sent with it queue behind it
   * and go into the next group commit together. The lock is let go once the server is seen waiting on it.
   */
  async function whileTaskLocked<T>(issueId: string, start: () => Promise<T>): Promise<T> {
    let release!: () => void;
    const hold = new Promise<void>((resolve) => { release = resolve; });
    let locked!: (pid: number) => void;
    const gotLock = new Promise<number>((resolve) => { locked = resolve; });
    const holding = db.transaction(async (tx) => {
      await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, issueId)).for("update");
      const [row] = await tx.execute(sql`select pg_backend_pid() as pid`) as unknown as Array<{ pid: number }>;
      locked(Number(row!.pid));
      await hold;
    });
    const holderPid = await gotLock;
    const writing = start();
    try {
      await expect.poll(async () => {
        const rows = await db.execute(sql`select count(*)::int as n from pg_stat_activity where ${holderPid} = any(pg_blocking_pids(pid))`);
        return Number((rows as unknown as Array<{ n: number }>)[0]?.n ?? 0);
      }, { timeout: 60_000 }).toBeGreaterThan(0);
    } finally {
      release();
      await holding;
    }
    return writing;
  }

  /** The activity row of each returned comment, matched by the comment's id, as the company's activity route returns it. */
  async function commentRows(userId: string, companyId: string, commentIds: string[]) {
    const rows = await companyActivity(userId, companyId);
    return commentIds.map((commentId) => rows.find((row) => row.action === "issue.comment_added" && row.details?.commentId === commentId));
  }

  /** Rows the database wrote in one transaction share its timestamp: the group commit held more than one request. */
  function sharedCommits(rows: Array<ActivityRow | undefined>) {
    const counts = new Map<string, number>();
    for (const row of rows) if (row) counts.set(row.createdAt, (counts.get(row.createdAt) ?? 0) + 1);
    return Math.max(0, ...counts.values());
  }

  it("names each key on its own row when two of one person's keys write at once through one group commit", async () => {
    const { userId, companyId } = await setup();
    const first = await makeKey(userId, companyId);
    const second = await makeKey(userId, companyId, SECOND_KEY_NAME);
    const created = await request(origin).post(`/api/companies/${companyId}/issues`).set(asPerson(userId))
      .send({ title: "Collect the example answers", status: "todo" });
    expect(created.status, failure(created)).toBe(201);
    const issueId = created.body.id as string;

    const writers = [first, second, first, second];
    const responses = await whileTaskLocked(issueId, () => Promise.all(writers.map((key, index) =>
      chatComment(issueId, withKey(key.token), `Answer ${index + 1} is in.`))));
    expect(responses.map((res) => res.status), responses.map(failure).join("; ")).toEqual(writers.map(() => 201));

    const rows = await commentRows(userId, companyId, responses.map((res) => res.body.id as string));
    // The writes overlapped: the group commit after the first one held the others together.
    expect(sharedCommits(rows)).toBeGreaterThanOrEqual(2);
    expect(rows.map((row) => [row?.actorId, actedVia(row)])).toEqual(writers.map((key) => [
      userId, { kind: "user_key", keyId: key.keyId, keyName: key === first ? KEY_NAME : SECOND_KEY_NAME },
    ]));
  });

  it("names each key on its own row in a mixed group commit, and nothing on the signed-in session's rows", async () => {
    const { userId, companyId } = await setup();
    const first = await makeKey(userId, companyId);
    const second = await makeKey(userId, companyId, SECOND_KEY_NAME);
    const created = await request(origin).post(`/api/companies/${companyId}/issues`).set(asPerson(userId))
      .send({ title: "Gather the example notes", status: "todo" });
    expect(created.status, failure(created)).toBe(201);
    const issueId = created.body.id as string;

    const writers = [first, second, null, first, second, null];
    const responses = await whileTaskLocked(issueId, () => Promise.all(writers.map((key, index) =>
      chatComment(issueId, key ? withKey(key.token) : asPerson(userId), `Note ${index + 1}.`))));
    expect(responses.map((res) => res.status), responses.map(failure).join("; ")).toEqual(writers.map(() => 201));

    const rows = await commentRows(userId, companyId, responses.map((res) => res.body.id as string));
    expect(sharedCommits(rows)).toBeGreaterThanOrEqual(2);
    expect(rows.map((row) => [row?.actorId, actedVia(row)])).toEqual(writers.map((key) => [
      userId, key ? { kind: "user_key", keyId: key.keyId, keyName: key === first ? KEY_NAME : SECOND_KEY_NAME } : null,
    ]));
  });

  it("names the key on a task's cancel and reopen, and nothing on a row the person posts directly with it", async () => {
    const { userId, companyId } = await setup();
    const { keyId, token } = await makeKey(userId, companyId, SECOND_KEY_NAME);
    const created = await request(origin).post(`/api/companies/${companyId}/issues`).set(asPerson(userId))
      .send({ title: "Draft the example letter", status: "todo" });
    expect(created.status, failure(created)).toBe(201);
    const issueId = created.body.id as string;

    const cancelled = await request(origin).post(`/api/issues/${issueId}/cancel`).set(withKey(token)).send({ reason: "Not needed this week." });
    expect(cancelled.status, failure(cancelled)).toBe(200);
    const reopened = await request(origin).post(`/api/issues/${issueId}/reopen`).set(withKey(token)).send({});
    expect(reopened.status, failure(reopened)).toBe(200);
    // A row the caller writes itself, through the activity route, is the caller's statement: it names no key.
    const posted = await request(origin).post(`/api/companies/${companyId}/activity`).set(withKey(token)).send({
      actorType: "user", actorId: userId, action: "example.noted", entityType: "issue", entityId: issueId, details: { note: "kept" },
    });
    expect(posted.status, failure(posted)).toBe(201);

    const expected = { kind: "user_key", keyId, keyName: SECOND_KEY_NAME };
    const fromTask = await taskActivity(userId, issueId);
    const fromCompany = await companyActivity(userId, companyId);
    for (const action of ["issue.cancelled", "issue.reopened"]) {
      const taskRow = fromTask.find((row) => row.action === action);
      const companyRow = fromCompany.find((row) => row.action === action && row.entityId === issueId);
      expect([action, taskRow?.actorId, actedVia(taskRow)]).toEqual([action, userId, expected]);
      expect([action, companyRow?.actorId, actedVia(companyRow)]).toEqual([action, userId, expected]);
    }
    const direct = fromCompany.find((row) => row.action === "example.noted");
    expect(direct?.details).toEqual({ note: "kept" });
  });

  // ---- Rows the server did not attribute ----

  it("shows no origin on a row written before the server recorded origins, and keeps that row's details as stored", async () => {
    const { userId, companyId } = await setup();
    const created = await request(origin).post(`/api/companies/${companyId}/issues`).set(asPerson(userId))
      .send({ title: "Sort the example files", status: "todo" });
    expect(created.status, failure(created)).toBe(201);
    const issueId = created.body.id as string;
    // A row in the shape an older server stored for a direct post: the caller's details as given, with a
    // caller-written `details.actedVia` among them, and no origin of the server's own. Inserted with the old columns only.
    const legacyDetails = { note: "Filed by an older script.", actedVia: { kind: "user_key", keyId: randomUUID(), keyName: "Forged Example" } };
    const legacyId = randomUUID();
    await db.execute(sql`insert into activity_log (id, company_id, actor_type, actor_id, action, entity_type, entity_id, details)
      values (${legacyId}, ${companyId}, 'user', ${userId}, 'example.legacy_noted', 'issue', ${issueId}, ${JSON.stringify(legacyDetails)}::jsonb)`);
    const stored = async () => ((await db.execute(sql`select details::text as details from activity_log where id = ${legacyId}`)) as unknown as
      Array<{ details: string }>)[0]?.details;
    const storedBefore = await stored();

    // The person may read the audit feed in full, so it returns each row's details.
    await db.insert(principalPermissionGrants).values({ companyId, principalType: "user", principalId: userId, permissionKey: "audit:view_agent_actions" });
    const audit = await request(origin).get(`/api/companies/${companyId}/audit/agent-actions`).query({ actorScope: "all", limit: 200 }).set(asPerson(userId));
    expect(audit.status, failure(audit)).toBe(200);
    expect(audit.body.accessTier).toBe("full");
    const feeds = {
      company: (await companyActivity(userId, companyId)).find((row) => row.id === legacyId),
      task: (await taskActivity(userId, issueId)).find((row) => row.id === legacyId),
      audit: (audit.body.items as ActivityRow[]).find((row) => row.id === legacyId),
    };
    for (const [feed, row] of Object.entries(feeds)) {
      expect({ feed, actedVia: actedVia(row), details: row?.details }).toStrictEqual({ feed, actedVia: null, details: legacyDetails });
    }
    expect(await stored()).toBe(storedBefore);
  });

  it("records no origin on a row a caller posts directly with a key, whatever origin the caller supplies", async () => {
    const { userId, companyId } = await setup();
    const { token } = await makeKey(userId, companyId);
    const created = await request(origin).post(`/api/companies/${companyId}/issues`).set(asPerson(userId))
      .send({ title: "Check the example totals", status: "todo" });
    expect(created.status, failure(created)).toBe(201);
    const issueId = created.body.id as string;
    const supplied = { kind: "user_key", keyId: randomUUID(), keyName: "Forged Example" };
    const posted = await request(origin).post(`/api/companies/${companyId}/activity`).set(withKey(token)).send({
      actorType: "user", actorId: userId, action: "example.noted", entityType: "issue", entityId: issueId,
      details: { note: "kept", actedVia: supplied }, actedVia: supplied,
    });
    expect(posted.status, failure(posted)).toBe(201);
    const rows = {
      created: posted.body as ActivityRow,
      company: (await companyActivity(userId, companyId)).find((row) => row.action === "example.noted"),
      task: (await taskActivity(userId, issueId)).find((row) => row.action === "example.noted"),
    };
    for (const [read, row] of Object.entries(rows)) {
      expect({ read, actedVia: actedVia(row), details: row?.details }).toStrictEqual({ read, actedVia: null, details: { note: "kept" } });
    }
  });

  it("keeps both self-revoke rows but names a scoped key only in its own company", async () => {
    const { userId, companyId } = await setup();
    const { keyId, token } = await makeKey(userId, companyId);
    const otherId = randomUUID();
    await db.insert(companies).values({ id: otherId, name: "Birch Example", issuePrefix: "BIRCH" });
    await db.insert(companyMemberships).values({ companyId: otherId, principalType: "user", principalId: userId, membershipRole: "owner", status: "active" });

    const revoked = await request(origin).post("/api/cli-auth/revoke-current").set(withKey(token)).send({});
    expect(revoked.status, failure(revoked)).toBe(200);
    const revokeRow = async (id: string) => (await companyActivity(userId, id)).find((row) =>
      row.action === "board_api_key.revoked" && row.actorId === userId && row.details?.boardApiKeyId === keyId);
    expect((await revokeRow(companyId))?.actedVia).toEqual({ kind: "user_key", keyId, keyName: KEY_NAME });
    expect((await revokeRow(otherId))?.actedVia).toBeNull();
  });

  it("hides the key from a support session on a row whose details it hides, in all three activity views", async () => {
    const { userId, companyId } = await setup();
    const { keyId, token } = await makeKey(userId, companyId);
    const created = await request(origin).post(`/api/companies/${companyId}/issues`).set(withKey(token)).send({ title: "Label the example boxes", status: "todo" });
    expect(created.status, failure(created)).toBe(201);
    const issueId = created.body.id as string;
    // A support session sees a tool entry's details only when it knows the entry's source. This one names none.
    const profile = await request(origin).post(`/api/companies/${companyId}/tools/profiles`).set(withKey(token))
      .send({ profileKey: "example-profile", name: "Example profile" });
    expect(profile.status, failure(profile)).toBe(201);
    // The same kind of entry on the task, so that the task's own activity has one too.
    await db.insert(activityLog).values({ companyId, actorType: "user", actorId: userId, action: "tool_example.noted", entityType: "issue", entityId: issueId,
      details: { note: "Hidden from support." }, actedVia: { kind: "user_key", keyId, keyName: KEY_NAME } });

    // A comment names a run that used Google Workspace in the snippet logged by the comment route.
    const agentId = randomUUID(), runId = randomUUID(), applicationId = randomUUID(), connectionId = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId, name: "Example Worker" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, invocationSource: "assignment", status: "succeeded" });
    await db.insert(toolApplications).values({ id: applicationId, companyId, name: "Google Workspace", type: "mcp_http" });
    await db.insert(toolConnections).values({ id: connectionId, companyId, applicationId, name: "Google Workspace",
      uid: `google-workspace/${connectionId}`, transport: "mcp_remote", config: { sourceTemplateKey: "google-workspace" } });
    await db.insert(toolCallEvents).values({ companyId, connectionId, runId, eventType: "call_completed" });
    const commented = await request(origin).post(`/api/issues/${issueId}/comments`).set(withKey(token)).send({ body: `Please check run ${runId}.` });
    expect(commented.status, failure(commented)).toBe(201);
    const fact = (await taskActivity(userId, issueId)).find((row) => row.action === "issue.comment_added" && row.details?.commentId === commented.body.id);
    expect(String(fact?.details?.bodySnippet).includes(runId)).toBe(true);

    // Two tasks with comments exercise the batched query. The second comment's origin stays visible.
    const other = await request(origin).post(`/api/companies/${companyId}/issues`).set(asPerson(userId)).send({ title: "Check the labels", status: "todo" });
    expect(other.status, failure(other)).toBe(201);
    const ordinary = await request(origin).post(`/api/issues/${other.body.id}/comments`).set(withKey(token)).send({ body: "Labels checked." });
    expect(ordinary.status, failure(ordinary)).toBe(201);

    // Paperclip staff arrive with Cloud's trusted headers and the support marker; this one may read the company in full.
    const staffId = `staff-${randomUUID().slice(0, 8)}`;
    await db.insert(authUsers).values({ id: staffId, name: "Example Staff", email: `${staffId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: staffId, membershipRole: "owner", status: "active" });
    await db.insert(principalPermissionGrants).values([userId, staffId].map((principalId) =>
      ({ companyId, principalType: "user" as const, principalId, permissionKey: "audit:view_agent_actions" as const }))).onConflictDoNothing();
    const tenantToken = randomBytes(24).toString("hex");
    const previousToken = process.env.PAPERCLIP_CLOUD_TENANT_SERVER_TOKEN;
    process.env.PAPERCLIP_CLOUD_TENANT_SERVER_TOKEN = tenantToken;
    try {
      const support = { "x-paperclip-cloud-tenant-token": tenantToken, "x-paperclip-cloud-user-id": staffId, "x-paperclip-cloud-user-email": `${staffId}@example.test`,
        "x-paperclip-cloud-stack-id": "stack-example", "x-paperclip-cloud-stack-role": "owner", "x-paperclip-cloud-support-session": "1", origin };
      const views = {
        company: { path: `/api/companies/${companyId}/activity?limit=200`, action: "tool_profile.created" },
        audit: { path: `/api/companies/${companyId}/audit/agent-actions?actorScope=all&limit=200`, action: "tool_profile.created" },
        task: { path: `/api/issues/${issueId}/activity`, action: "tool_example.noted" },
      };
      for (const [view, { path, action }] of Object.entries(views)) {
        const read = async (headers: Record<string, string>) => {
          const res = await request(origin).get(path).set(headers);
          expect(res.status, `${view}: ${failure(res)}`).toBe(200);
          const rows = (Array.isArray(res.body) ? res.body : res.body.items) as ActivityRow[];
          const row = rows.find((entry) => entry.action === action);
          return { view, actorId: row?.actorId, details: Boolean(row?.details), actedVia: actedVia(row) };
        };
        expect(await read(asPerson(userId))).toEqual({ view, actorId: userId, details: true, actedVia: { kind: "user_key", keyId, keyName: KEY_NAME } });
        expect(await read(support)).toEqual({ view, actorId: userId, details: false, actedVia: null });
      }

      const activity = await request(origin).get(views.task.path).set(support);
      expect(activity.status, failure(activity)).toBe(200);
      const hidden = (activity.body as ActivityRow[]).find((row) => row.id === fact!.id);
      expect(hidden?.details === null).toBe(true);
      const inputs = {
        "comment-inputs": `/api/issues/${issueId}/activity?view=comment-inputs&commentIds=${commented.body.id}`,
        "issue chat-bootstrap": `/api/issues/${issueId}/chat-bootstrap`,
        "company chat-bootstrap": `/api/companies/${companyId}/issues/chat-bootstrap?ids=${issueId},${other.body.id}`,
      };
      const expected = { kind: "user_key", keyId, keyName: KEY_NAME };
      for (const [view, path] of Object.entries(inputs)) {
        const read = async (headers: Record<string, string>) => {
          const res = await request(origin).get(path).set(headers);
          expect(res.status, `${view}: ${failure(res)}`).toBe(200);
          if (view === "company chat-bootstrap") {
            const otherRows = res.body.items[1].commentInputFacts as ActivityRow[];
            expect(otherRows.find((row) => row.details?.commentId === ordinary.body.id)?.actedVia, view).toEqual(expected);
          }
          const rows = (Array.isArray(res.body) ? res.body : (res.body.items?.[0] ?? res.body).commentInputFacts) as ActivityRow[];
          const row = rows.find((entry) => entry.id === fact!.id);
          expect(row?.actorId, view).toBe(userId);
          return row!.actedVia;
        };
        expect(await read(asPerson(userId)), view).toEqual(expected);
        const via = await read(support);
        const text = JSON.stringify([via]);
        expect.soft({ isNull: via === null, hasId: text.includes(keyId), hasName: text.includes(KEY_NAME) }, view)
          .toEqual({ isNull: true, hasId: false, hasName: false });
      }
    } finally {
      if (previousToken === undefined) delete process.env.PAPERCLIP_CLOUD_TENANT_SERVER_TOKEN;
      else process.env.PAPERCLIP_CLOUD_TENANT_SERVER_TOKEN = previousToken;
    }
  });

  it("omits the origin from a private task's plugin event and plugin audit search", async () => {
    const { userId, companyId } = await setup();
    await db.insert(instanceUserRoles).values({ userId, role: "instance_admin" });
    // A local SDK worker subscribes without a filter. Its board route waits for the delivery itself.
    const plugin = await mkdtemp(join(directory, "subscriber-"));
    const manifest = {
      id: "example.subscriber", apiVersion: 1, version: "1.0.0", displayName: "Example subscriber",
      description: "Reports the first task creation.", author: "Example", categories: ["automation"],
      capabilities: ["events.subscribe", "authorization.audit.read", "api.routes.register"],
      entrypoints: { worker: "./worker.js" },
      apiRoutes: [{ routeKey: "receipt", method: "GET", path: "/receipt", auth: "board",
        capability: "api.routes.register", companyResolution: { from: "query", key: "companyId" } }],
    };
    await writeFile(join(plugin, "package.json"), JSON.stringify({
      name: "example-subscriber", type: "module", version: manifest.version, paperclipPlugin: { manifest: "./manifest.js" },
    }));
    await writeFile(join(plugin, "manifest.js"), `export default ${JSON.stringify(manifest)};`);
    await writeFile(join(plugin, "worker.js"), `
      import { definePlugin, runWorker } from ${JSON.stringify(import.meta.resolve("@paperclipai/plugin-sdk"))};
      let context;
      const { promise, resolve } = Promise.withResolvers();
      const plugin = definePlugin({
        async setup(ctx) {
          context = ctx;
          ctx.events.on("issue.created", resolve);
        },
        async onApiRequest({ companyId }) {
          const event = await promise;
          const rows = await context.authorization.audit.search({ companyId, entityId: event.entityId, action: event.eventType });
          return { body: { event, rows } };
        },
      });
      export default plugin;
      runWorker(plugin, import.meta.url);
    `);
    const installed = await request(origin).post("/api/plugins/install").set(asPerson(userId)).send({ packageName: plugin, isLocalPath: true });
    expect(installed.status, failure(installed)).toBe(200);
    expect(installed.body.status).toBe("ready");

    try {
      const { keyId, token } = await makeKey(userId, companyId);
      const created = await request(origin).post(`/api/companies/${companyId}/issues`).set(withKey(token))
        .send({ title: "Private example", visibility: "private", status: "todo" });
      expect(created.status, failure(created)).toBe(201);
      expect(created.body.visibility).toBe("private");
      const issueId = created.body.id;
      const row = (await taskActivity(userId, issueId)).find((entry) => entry.action === "issue.created");
      expect(row?.actedVia).toEqual({ kind: "user_key", keyId, keyName: KEY_NAME });

      const receipt = await request(origin).get(`/api/plugins/${installed.body.id}/api/receipt`).query({ companyId }).set(asPerson(userId));
      expect(receipt.status, failure(receipt)).toBe(200);
      const { event, rows } = receipt.body;
      expect(event).toMatchObject({ companyId, eventType: "issue.created", entityId: issueId, payload: expect.any(Object) });
      expect(rows.map((entry: ActivityRow) => entry.id)).toEqual([row!.id]);
      expect({ event: "actedVia" in event.payload, audit: "actedVia" in rows[0] }).toEqual({ event: false, audit: false });
      for (const value of [keyId, KEY_NAME, "actedVia"]) expect(JSON.stringify(receipt.body)).not.toContain(value);
    } finally {
      const removed = await request(origin).delete(`/api/plugins/${installed.body.id}`).set(asPerson(userId));
      expect(removed.status, failure(removed)).toBe(200);
    }
  }, 60_000);
});
