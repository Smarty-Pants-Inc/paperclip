import { createHash, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import express from "express";
import request from "supertest";
import { WebSocket } from "ws";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agentApiKeys, agents, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, issues, type Db } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { logger } from "../middleware/logger.js";
import { setupLiveEventsWebSocketServer } from "../realtime/live-events-ws.js";
import { fileResourceRoutes } from "../routes/file-resources.js";
import { issueRoutes } from "../routes/issues.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// An activity entry can name a task by its number (a refused call). Its live event must not make the open pages load
// everything again. Real sockets, routes and PostgreSQL; a page is a client
// that greets the server and names its interests as the browser does.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("the live event of an entry without a task", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  let http: Server;
  let localHttp: Server;
  const socketServers: Array<ReturnType<typeof setupLiveEventsWebSocketServer>> = [];
  let actor: express.Request["actor"];
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("live-event-ids-");
    db = createDb(database.connectionString);
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = actor; next(); });
    app.use("/api", fileResourceRoutes(db), issueRoutes(db, {} as never));
    app.use(errorHandler);
    http = createServer(app);
    http.listen(0, "127.0.0.1");
    await once(http, "listening");
    socketServers.push(setupLiveEventsWebSocketServer(http, db, { deploymentMode: "authenticated", allowedHostnames: ["127.0.0.1"],
      resolveSessionFromHeaders: async headers => {
        const userId = headers.get("x-test-user");
        return userId ? { session: { id: `session-${userId}`, userId }, user: { id: userId, name: "Person", email: `${userId}@example.test` } } as never : null;
      } }));
    // The same company's events for a board that runs on the person's own machine, without a sign-in.
    localHttp = createServer();
    localHttp.listen(0, "127.0.0.1");
    await once(localHttp, "listening");
    socketServers.push(setupLiveEventsWebSocketServer(localHttp, db, { deploymentMode: "local_trusted" }));
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    for (const client of socketServers.flatMap(server => [...server.clients])) client.terminate();
    for (const server of [http, localHttp]) {
      server?.closeAllConnections();
      if (server) await new Promise<void>(resolve => { server.close(() => resolve()); });
    }
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  async function company() {
    const prefix = "V" + randomBytes(3).toString("hex").toUpperCase();
    const [row] = await db.insert(companies).values({ name: "Team", issuePrefix: prefix }).returning();
    const companyId = row!.id, people = [randomUUID(), randomUUID()];
    for (const id of people) {
      await db.insert(authUsers).values({ id, name: "Person", email: `${id}@example.test`, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id, status: "active", membershipRole: "owner" });
    }
    const [agent] = await db.insert(agents).values({ companyId, name: "Reader", role: "engineer", adapterType: "process", status: "idle" }).returning();
    const [task] = await db.insert(issues).values({ companyId, title: "Seen", status: "todo", issueNumber: 7, identifier: `${prefix}-7` }).returning();
    const token = randomBytes(16).toString("hex");
    await db.insert(agentApiKeys).values({ companyId, agentId: agent!.id, name: "Key", responsibleUserId: people[0]!, keyHash: createHash("sha256").update(token).digest("hex") });
    return { companyId, people, agent: agent!, task: task!, token };
  }
  async function page(companyId: string, headers: Record<string, string>, { server = http, older = false } = {}) {
    const origin = `127.0.0.1:${(server.address() as AddressInfo).port}`;
    const socket = new WebSocket(`ws://${origin}/api/companies/${companyId}/events/ws`, { headers: { ...headers, ...(headers.authorization ? {} : { origin: `http://${origin}` }) } });
    const received: Array<{ type: string; payload?: Record<string, unknown> }> = [];
    let revision = 0;
    const nameInterests = () => socket.send(JSON.stringify({ type: "live.interests", version: 1, revision: ++revision, runIds: [] }));
    socket.on("message", bytes => {
      const frame = JSON.parse(bytes.toString());
      received.push(frame);
      // As the browser: it names its interests anew, and reads all its live queries again.
      if (frame.type === "live.resync") nameInterests();
    });
    await once(socket, "open");
    if (!older) {
      socket.send(JSON.stringify({ type: "live.hello", version: 1, capabilities: ["run-interests"] }));
      nameInterests();
      await vi.waitFor(() => expect(received.map(frame => frame.type)).toContain("live.subscribed"), { timeout: 10_000 });
    }
    return { open: () => socket.readyState === WebSocket.OPEN, resyncs: () => received.filter(frame => frame.type === "live.resync").length,
      saw: (action: string) => received.some(frame => frame.type === "activity.logged" && frame.payload?.action === action) };
  }

  const kinds: Array<[string, (f: Awaited<ReturnType<typeof company>>) => Array<ReturnType<typeof page>>]> = [
    ["two signed-in people", f => f.people.map(id => page(f.companyId, { "x-test-user": id }))],
    ["an agent's own connection", f => [page(f.companyId, { authorization: `Bearer ${f.token}` })]],
    ["a board on the person's own machine", f => [page(f.companyId, {}, { server: localHttp })]],
    ["a page that names no interests", f => [page(f.companyId, { "x-test-user": f.people[0]! }, { older: true })]],
  ];
  it.each(kinds)("leaves the open pages alone when an agent asks for a task's files by its number: %s", async (_kind, open) => {
    const f = await company();
    const pages = await Promise.all(open(f));
    const warned = vi.spyOn(logger, "warn");
    const failed = () => warned.mock.calls.filter(call => call.at(-1) === "live event authorization failed").length;
    try {
      actor = { type: "agent", source: "agent_key", agentId: f.agent.id, companyId: f.companyId };
      expect((await request(http).get(`/api/issues/${f.task.identifier}/file-resources/list`)).status).toBe(403);
      // Then a person renames the task. A page gets an event only after those before it, so all have dealt with the call.
      actor = { type: "board", source: "local_implicit", userId: f.people[0]!, companyIds: [f.companyId] };
      let title = 0;
      await vi.waitFor(async () => {
        expect((await request(http).patch(`/api/issues/${f.task.id}`).send({ title: `Seen ${++title}` })).status).toBe(200);
        expect(pages.map(opened => opened.saw("issue.updated"))).toEqual(pages.map(() => true));
      }, { timeout: 15_000, interval: 200 });
      expect({ reloads: pages.map(opened => opened.resyncs()), failedChecks: failed(), open: pages.map(opened => opened.open()) })
        .toEqual({ reloads: pages.map(() => 0), failedChecks: 0, open: pages.map(() => true) });
    } finally { warned.mockRestore(); }
  }, 60_000);

  it("still tells the open pages of a refused call that names the task by its id", async () => {
    const f = await company();
    const opened = await page(f.companyId, { "x-test-user": f.people[0]! });
    actor = { type: "agent", source: "agent_key", agentId: f.agent.id, companyId: f.companyId };
    expect((await request(http).get(`/api/issues/${f.task.id}/file-resources/list`)).status).toBe(403);
    await vi.waitFor(() => expect(opened.saw("issue.file_resource_list_denied")).toBe(true), { timeout: 10_000 });
    expect(opened.resyncs()).toBe(0);
  }, 60_000);
});
