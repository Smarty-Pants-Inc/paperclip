// Real PostgreSQL, the real live-events WebSocket route and real ws clients:
// shared per-event delivery preparation must preserve each client's exact wire bytes
// and still deliver nothing to a client without access.
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { WebSocket } from "ws";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agentApiKeys, agents, authUsers, companies, companyMemberships, createDb,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issueComments, issues, projects, type Db } from "@paperclipai/db";
import type { LiveEvent } from "@paperclipai/shared";
import { setupLiveEventsWebSocketServer } from "./live-events-ws.js";
import { publishLiveEvent } from "../services/live-events.js";
import { idleWorkSnapshot, subscribeIdleWorkSettled } from "../services/task-admission.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();

type Context = "owner-session" | "member-session" | "owner-cloud" | "owner-agent";
type Client = { socket: WebSocket; messages: string[]; events: LiveEvent[]; context: Context };

const normalizeWire = (raw: string) => raw
  .replace(/"id":\d+,"companyId"/, '"id":0,"companyId"')
  .replace(/"createdAt":"[^"]*"/, '"createdAt":""');

describe.skipIf(!support.supported)("shared live event delivery preserves wire bytes", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: Db;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-live-event-byte-equality");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterAll(async () => {
    await db?.$client.end();
    await database?.cleanup();
  });

  async function idle() {
    if (idleWorkSnapshot().active) {
      await new Promise<void>(resolve => { const off = subscribeIdleWorkSettled(() => { off(); resolve(); }); });
    }
  }

  async function waitFor(predicate: () => boolean, message: string, timeoutMs = 20_000) {
    const deadline = Date.now() + timeoutMs;
    while (!predicate()) {
      if (Date.now() > deadline) throw new Error(message);
      await new Promise(resolve => setTimeout(resolve, 10));
    }
  }

  it("gives every client the same bytes as a single client, and gives nothing to a client without access", async () => {
    const companyId = randomUUID();
    const owner = randomUUID(), member = randomUUID(), outsider = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Live byte equality", issuePrefix: `LB${companyId.slice(0, 6)}`.toUpperCase() });
    await db.insert(authUsers).values([owner, member, outsider].map(id => ({
      id, name: "Person", email: `${id}@example.test`, createdAt: new Date(), updatedAt: new Date(),
    })));
    await db.insert(companyMemberships).values([owner, member, outsider].map(principalId => ({
      companyId, principalType: "user", principalId, membershipRole: "operator", status: "active",
    })));
    const [agent] = await db.insert(agents).values({ companyId, name: "Agent", adapterType: "process" }).returning({ id: agents.id });
    const [reader] = await db.insert(agents).values({ companyId, name: "Reader", adapterType: "process" }).returning({ id: agents.id });
    const [project] = await db.insert(projects).values({ companyId, name: "Live" }).returning({ id: projects.id });
    const publicIssue = randomUUID();
    await db.insert(issues).values({ id: publicIssue, companyId, title: "Public task", description: "no mention here",
      projectId: project!.id, responsibleUserId: owner });
    const [publicRun] = await db.insert(heartbeatRuns).values({ companyId, agentId: agent!.id, issueId: publicIssue,
      scopeKind: "issue", status: "running" }).returning({ id: heartbeatRuns.id });
    const commentId = randomUUID();
    await db.insert(issueComments).values({ id: commentId, companyId, issueId: publicIssue, authorType: "user",
      authorUserId: owner, body: "A made-up comment body with enough text for a snippet." });
    const privateIssue = randomUUID();
    await db.insert(issues).values({ id: privateIssue, companyId, title: "Private task", description: "private",
      projectId: project!.id, responsibleUserId: owner, visibility: "private", privacyRootIssueId: privateIssue });
    const [privateRun] = await db.insert(heartbeatRuns).values({ companyId, agentId: agent!.id, issueId: privateIssue,
      scopeKind: "issue", status: "running" }).returning({ id: heartbeatRuns.id });
    const agentToken = `pcp_${randomUUID()}`;
    await db.insert(agentApiKeys).values({ agentId: reader!.id, companyId, name: "reader",
      keyHash: createHash("sha256").update(agentToken).digest("hex"), responsibleUserId: owner });

    const server = createServer();
    const wss = setupLiveEventsWebSocketServer(server, db, {
      deploymentMode: "authenticated",
      resolveSessionFromHeaders: async headers => {
        const userId = headers.get("x-fixture-session");
        return userId ? { user: { id: userId }, session: { id: randomUUID(), userId } } as never : null;
      },
      resolveCloudActor: async req => {
        const userId = req.headers["x-fixture-cloud"];
        return typeof userId === "string" ? { userId, companyIds: [companyId] } : null;
      },
    });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    const host = `127.0.0.1:${(server.address() as AddressInfo).port}`;

    const open = async (context: Context): Promise<Client> => {
      const headers = context === "owner-session" ? { "x-fixture-session": owner, origin: `http://${host}` }
        : context === "member-session" ? { "x-fixture-session": member, origin: `http://${host}` }
          : context === "owner-cloud" ? { "x-fixture-cloud": owner }
            : { authorization: `Bearer ${agentToken}` };
      const socket = new WebSocket(`ws://${host}/api/companies/${companyId}/events/ws`, { headers });
      const messages: string[] = [];
      const events: LiveEvent[] = [];
      socket.on("message", bytes => {
        const raw = bytes.toString();
        messages.push(raw);
        const frame = JSON.parse(raw) as LiveEvent;
        if (frame.type && !frame.type.startsWith("live.")) events.push(frame);
      });
      await once(socket, "open");
      const subscribed = once(socket, "message");
      socket.send(JSON.stringify({ type: "live.interests", version: 1, revision: 1, runIds: [publicRun!.id] }));
      await subscribed;
      return { socket, messages, events, context };
    };
    const close = async (client: Client) => {
      const closed = once(client.socket, "close");
      client.socket.close();
      await closed;
    };
    const publishRunEvent = () => publishLiveEvent({ companyId, type: "heartbeat.run.event", payload: {
      runId: publicRun!.id, agentId: agent!.id, issueId: publicIssue, seq: 1, eventType: "assistant",
      stream: "assistant", level: "info", message: "run output", payload: { text: "run output" },
    } });
    const publishComment = () => publishLiveEvent({ companyId, type: "activity.logged", payload: {
      action: "issue.comment_added", entityType: "issue", entityId: publicIssue, actorType: "user", actorId: owner,
      details: { commentId, body: "comment body" },
    } });
    const publishStatus = () => publishLiveEvent({ companyId, type: "heartbeat.run.status", payload: {
      runId: publicRun!.id, agentId: agent!.id, issueId: publicIssue, status: "failed",
    } });
    const eventTypes = [
      ["run", publishRunEvent],
      ["comment", publishComment],
      ["status", publishStatus],
    ] as const;
    const rawFor = (client: Client, event: LiveEvent) =>
      client.messages.find(raw => {
        const frame = JSON.parse(raw) as LiveEvent;
        return frame.id === event.id && frame.type === event.type;
      });

    try {
      // One client per context gives the reference bytes of today's single-client path.
      const baseline = new Map<string, string>();
      for (const context of ["owner-session", "member-session", "owner-cloud", "owner-agent"] as const) {
        const client = await open(context);
        for (const [name, publish] of eventTypes) {
          const event = publish();
          await waitFor(() => rawFor(client, event) !== undefined, `${context} baseline ${name} missing`);
          baseline.set(`${context}:${name}`, normalizeWire(rawFor(client, event)!));
        }
        await idle();
        await close(client);
      }

      const contexts: Context[] = [
        "owner-session", "owner-session", "owner-session",
        "member-session", "member-session", "member-session",
        "owner-cloud", "owner-cloud",
        "owner-agent", "owner-agent",
      ];
      const clients = await Promise.all(contexts.map(context => open(context)));
      for (const [name, publish] of eventTypes) {
        const event = publish();
        await waitFor(() => clients.every(client => rawFor(client, event) !== undefined), `${name} event missing`);
        const rawByClient = clients.map(client => rawFor(client, event)!);
        const byContext = new Map<Context, string[]>();
        for (let index = 0; index < clients.length; index++) {
          const client = clients[index]!;
          const raw = rawByClient[index]!;
          const normalized = normalizeWire(raw);
          expect(normalized, `${client.context} ${name} bytes differ from baseline`).toBe(baseline.get(`${client.context}:${name}`));
          const siblings = byContext.get(client.context) ?? [];
          siblings.push(raw);
          byContext.set(client.context, siblings);
        }
        for (const [context, raws] of byContext) {
          expect(new Set(raws).size, `${context} ${name} raw wire bytes are identical`).toBe(1);
        }
        if (name === "run") expect(new Set(rawByClient).size, "run raw wire bytes are identical for every client").toBe(1);
        await idle();
      }
      for (const client of clients) await close(client);
      await idle();

      const connectPrivate = async (userId: string) => {
        const socket = new WebSocket(`ws://${host}/api/companies/${companyId}/events/ws`, {
          headers: { "x-fixture-session": userId, origin: `http://${host}` },
        });
        const messages: string[] = [];
        socket.on("message", bytes => messages.push(bytes.toString()));
        await once(socket, "open");
        const subscribed = once(socket, "message");
        socket.send(JSON.stringify({ type: "live.interests", version: 1, revision: 1, runIds: [privateRun!.id] }));
        await subscribed;
        return { socket, messages };
      };
      const ownerPrivate = await connectPrivate(owner);
      const outsiderSocket = await connectPrivate(outsider);
      const ownerMessages = ownerPrivate.messages;
      const outsiderMessages = outsiderSocket.messages;
      const privateRunEvent = publishLiveEvent({ companyId, type: "heartbeat.run.event", payload: {
        runId: privateRun!.id, agentId: agent!.id, issueId: privateIssue, seq: 2, eventType: "assistant",
        stream: "assistant", level: "info", message: "private output", payload: { text: "private output" },
      } });
      const privateComment = publishLiveEvent({ companyId, type: "activity.logged", payload: {
        action: "issue.comment_added", entityType: "issue", entityId: privateIssue, actorType: "user", actorId: owner,
        details: { commentId, body: "private comment" },
      } });
      const privateStatus = publishLiveEvent({ companyId, type: "heartbeat.run.status", payload: {
        runId: privateRun!.id, agentId: agent!.id, issueId: privateIssue, status: "failed",
      } });
      const privateIds = new Set([privateRunEvent.id, privateComment.id, privateStatus.id]);
      const carrier = (messages: string[]) => messages.map(raw => JSON.parse(raw) as LiveEvent)
        .filter(frame => frame.id !== undefined && privateIds.has(frame.id));
      await waitFor(() => carrier(ownerMessages).length === 3, "owner did not receive private events");
      await idle();
      expect(carrier(outsiderMessages)).toEqual([]);
      expect(outsiderMessages.some(raw => [...privateIds].some(id => raw.includes(`"id":${id},`)))).toBe(false);
      expect(carrier(ownerMessages)).toHaveLength(3);
      for (const socket of [ownerPrivate.socket, outsiderSocket.socket]) {
        const closed = once(socket, "close");
        socket.close();
        await closed;
      }
    } finally {
      await Promise.all([...wss.clients].map(client => {
        const closed = new Promise<void>(resolve => client.on("close", resolve));
        client.terminate();
        return closed;
      }));
      await new Promise<void>(resolve => (wss as unknown as { close(cb: () => void): void }).close(() => resolve()));
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  }, 120_000);
});
