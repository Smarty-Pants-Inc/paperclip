import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { and, eq } from "drizzle-orm";
import { WebSocket } from "ws";
import { afterAll, beforeAll, describe, expect, it, onTestFinished } from "vitest";
import { agentApiKeys, agents, authUsers, companies, companyMemberships, createDb, databaseStatementCount,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issueAccessGrants, issues, type Db } from "@paperclipai/db";
import type { LiveEvent } from "@paperclipai/shared";
import { setupLiveEventsWebSocketServer } from "../realtime/live-events-ws.js";
import { publishLiveEvent } from "../services/live-events.js";
import { idleWorkSnapshot, subscribeIdleWorkSettled } from "../services/task-admission.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// Fork: every board page and every reader that holds the live-event socket open is sent each event of a run it
// watches, and each socket read the person's access, the run's binding, the task decision and the run's secret
// redactions for itself. The work for one run event grew with the number of open sockets: a person with three
// cloud pages open cost three times one page. These budgets measure separate events, not queued bursts:
// each delivery settles before the next publish. The existing membership and run-binding caches still apply.
// Real PostgreSQL, the real live-event route on a real HTTP server, real ws clients, the real publisher.
const support = await getEmbeddedPostgresTestSupport();

type Source = "session" | "cloud_tenant" | "agent_key";
type Client = { socket: WebSocket; events: LiveEvent[] };

describe.skipIf(!support.supported)("one run event delivered to many live sockets", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: Db;
  const previousPrivacy = process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-live-run-event-fanout");
    db = createDb(database.connectionString);
    process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = "enforce";
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    if (previousPrivacy === undefined) delete process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
    else process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = previousPrivacy;
    await db?.$client.end();
    await database?.cleanup();
  });

  async function fixture(visibility: "company" | "private" = "company") {
    const companyId = randomUUID(), owner = randomUUID(), other = randomUUID(), guest = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Live fan-out", issuePrefix: `LF${companyId.slice(0, 6)}` });
    await db.insert(authUsers).values([owner, other, guest].map(id => ({ id, name: "Person", email: `${id}@example.test`,
      createdAt: new Date(), updatedAt: new Date() })));
    await db.insert(companyMemberships).values([owner, other, guest].map(principalId => ({ companyId, principalType: "user",
      principalId, membershipRole: "operator", status: "active" })));
    const [agent] = await db.insert(agents).values({ companyId, name: "Agent", adapterType: "process" }).returning({ id: agents.id });
    const [reader] = await db.insert(agents).values({ companyId, name: "Reader", adapterType: "process" }).returning({ id: agents.id });
    const issueId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Task", responsibleUserId: owner,
      ...(visibility === "private" ? { visibility: "private", privacyRootIssueId: issueId } : {}) });
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId: agent!.id, issueId, scopeKind: "issue", status: "running" })
      .returning({ id: heartbeatRuns.id });
    const keys = new Map<string, string>();
    const agentKey = async (agentId: string, responsibleUserId: string) => {
      const token = `pcp_${randomUUID()}`;
      const [row] = await db.insert(agentApiKeys).values({ agentId, companyId, name: "reader",
        keyHash: createHash("sha256").update(token).digest("hex"), responsibleUserId }).returning({ id: agentApiKeys.id });
      keys.set(token, row!.id);
      return token;
    };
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
    onTestFinished(async () => {
      await Promise.all([...wss.clients].map(client => {
        const closed = new Promise<void>(resolve => client.on("close", resolve));
        client.terminate();
        return closed;
      }));
      await new Promise<void>(resolve => server.close(() => resolve()));
    });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    const connect = async (source: Source, who: string): Promise<Client> => {
      const host = `127.0.0.1:${(server.address() as AddressInfo).port}`;
      const headers = source === "session" ? { "x-fixture-session": who, origin: `http://${host}` }
        : source === "cloud_tenant" ? { "x-fixture-cloud": who } : { authorization: `Bearer ${who}` };
      const socket = new WebSocket(`ws://${host}/api/companies/${companyId}/events/ws`, { headers });
      const events: LiveEvent[] = [];
      socket.on("message", bytes => events.push(JSON.parse(bytes.toString())));
      await once(socket, "open");
      const subscribed = once(socket, "message");
      socket.send(JSON.stringify({ type: "live.interests", version: 1, revision: 1, runIds: [run!.id] }));
      await subscribed;
      return { socket, events };
    };
    let seq = 0;
    // A native run event as the control-plane port publishes it: its payload carries the PRP event, so it is redacted.
    const publish = () => publishLiveEvent({ companyId, type: "heartbeat.run.event", payload: {
      runId: run!.id, agentId: agent!.id, issueId, seq: ++seq, eventType: "item.delta", stream: "assistant", level: "info",
      payload: { prpEvent: { sourceKind: "runner", eventType: "item.delta", payload: { text: `token ${seq}` } } } } });
    return { companyId, issueId, owner, other, guest, reader: reader!.id, agentKey, keys, connect, publish };
  }
  type Fixture = Awaited<ReturnType<typeof fixture>>;

  const runEvents = (client: Client) => client.events.filter(event => event.type === "heartbeat.run.event");
  async function idle() {
    if (idleWorkSnapshot().active) await new Promise<void>(resolve => { const off = subscribeIdleWorkSettled(() => { off(); resolve(); }); });
  }
  // Publish one event, wait until each receiver has it and every socket's delivery has settled.
  async function deliver(f: Fixture, receivers: Client[], all: Client[]) {
    const event = f.publish();
    await expect.poll(() => receivers.every(c => runEvents(c).some(e => e.id === event.id)), { timeout: 20_000 }).toBe(true);
    await Promise.all(all.map(async ({ socket }) => { const pong = once(socket, "pong"); socket.ping(); await pong; }));
    await idle();
    return event;
  }
  const got = (client: Client, event: LiveEvent) => runEvents(client).some(e => e.id === event.id);

  async function statementsPerEvent(source: Source, sockets: number) {
    const f = await fixture();
    const who = source === "agent_key" ? await f.agentKey(f.reader, f.owner) : f.owner;
    const clients = await Promise.all(Array.from({ length: sockets }, () => f.connect(source, who)));
    await deliver(f, clients, clients);
    const before = databaseStatementCount();
    const events = 3;
    for (let i = 0; i < events; i++) await deliver(f, clients, clients);
    return (databaseStatementCount() - before) / events;
  }

  describe.each([
    { ttl: 0, cloud: 4, key: 9 }, // Container image
    { ttl: 5_000, cloud: 2, key: 7 }, // Server default
  ])("separate run events with membership cache TTL $ttl ms", ({ ttl, cloud, key }) => {
    beforeAll(() => {
      const previous = process.env.PAPERCLIP_MEMBERSHIP_READ_CACHE_TTL_MS;
      process.env.PAPERCLIP_MEMBERSHIP_READ_CACHE_TTL_MS = String(ttl);
      return () => {
        if (previous === undefined) delete process.env.PAPERCLIP_MEMBERSHIP_READ_CACHE_TTL_MS;
        else process.env.PAPERCLIP_MEMBERSHIP_READ_CACHE_TTL_MS = previous;
      };
    });

    it.each(["session", "cloud_tenant", "agent_key"] as const)(
      "three %s sockets cost the same as one", async source => {
        const one = await statementsPerEvent(source, 1);
        const three = await statementsPerEvent(source, 3);
        expect(one).toBeGreaterThan(0);
        expect(three, `one socket ${one}, three sockets ${three}`).toBe(one);
      }, 120_000);

    it.each([["session", 5], ["cloud_tenant", cloud], ["agent_key", key]] as const)(
      "one %s socket costs at most %i statements including redaction", async (source, budget) => {
        expect(await statementsPerEvent(source, 1)).toBeLessThanOrEqual(budget);
      }, 120_000);
  });

  it("never sends a private task's run event to a socket that may not read the task", async () => {
    const f = await fixture("private");
    const owners = await Promise.all([f.connect("session", f.owner), f.connect("cloud_tenant", f.owner), f.connect("session", f.owner)]);
    const strangers = await Promise.all([f.connect("session", f.other), f.connect("cloud_tenant", f.other),
      f.connect("agent_key", await f.agentKey(f.reader, f.other))]);
    const all = [...owners, ...strangers];
    for (let i = 0; i < 3; i++) {
      const event = await deliver(f, owners, all);
      for (const stranger of strangers) expect(got(stranger, event)).toBe(false);
    }
  }, 120_000);

  it.each(["enforce", "shadow"] as const)("checks cloud membership for task notifications and run output in %s mode", async mode => {
    process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = mode;
    onTestFinished(() => { process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = "enforce"; });
    const f = await fixture();
    const owner = await f.connect("cloud_tenant", f.owner);
    const viewer = await f.connect("cloud_tenant", f.other);
    const all = [owner, viewer];
    const send = async (receivers: Client[]) => {
      const task = publishLiveEvent({ companyId: f.companyId, type: "activity.logged", payload: {
        action: "issue.updated", entityType: "issue", entityId: f.issueId, actorType: "system",
        details: { description: "not in the notification" },
      } });
      const progress = publishLiveEvent({ companyId: f.companyId, type: "agent_setup_progress.updated",
        payload: { progressId: randomUUID(), extra: "not in the notification" } });
      const output = await deliver(f, receivers, all);
      for (const client of all) {
        const messages = client.events.filter(e => e.id === task.id || e.id === progress.id || e.id === output.id);
        if (!receivers.includes(client)) {
          expect(messages).toEqual([]);
          continue;
        }
        expect(messages.map(e => e.id)).toEqual([task.id, progress.id, output.id]);
        expect(messages[0].payload).toMatchObject({ entityId: f.issueId, issueTitle: "Task" });
        expect(messages[0].payload).not.toHaveProperty("details");
        expect(messages[1].payload).toEqual({ progressId: progress.payload.progressId });
      }
    };
    await send(all);
    await db.update(companyMemberships).set({ status: "suspended" }).where(and(
      eq(companyMemberships.companyId, f.companyId), eq(companyMemberships.principalId, f.other)));
    await send([owner]);
  }, 120_000);

  it("stops a socket at the next run event after its person's membership is suspended", async () => {
    const f = await fixture();
    const suspended = await Promise.all([f.connect("session", f.other), f.connect("session", f.other), f.connect("cloud_tenant", f.other)]);
    const staying = await Promise.all([f.connect("session", f.owner), f.connect("cloud_tenant", f.owner)]);
    const all = [...suspended, ...staying];
    const first = await deliver(f, all, all);
    expect(suspended.every(c => got(c, first))).toBe(true);
    await db.update(companyMemberships).set({ status: "suspended" })
      .where(and(eq(companyMemberships.companyId, f.companyId), eq(companyMemberships.principalId, f.other)));
    for (let i = 0; i < 2; i++) {
      const event = await deliver(f, staying, all);
      for (const client of suspended) expect(got(client, event)).toBe(false);
    }
  }, 120_000);

  it("stops a socket at the next run event after its access to a private task is revoked", async () => {
    const f = await fixture("private");
    const [grant] = await db.insert(issueAccessGrants).values({ issueId: f.issueId, subjectType: "user", subjectId: f.guest,
      source: "explicit" }).returning({ id: issueAccessGrants.id });
    const guests = await Promise.all([f.connect("session", f.guest), f.connect("session", f.guest), f.connect("cloud_tenant", f.guest)]);
    const owners = await Promise.all([f.connect("session", f.owner), f.connect("cloud_tenant", f.owner)]);
    const all = [...guests, ...owners];
    const first = await deliver(f, all, all);
    expect(guests.every(c => got(c, first))).toBe(true);
    await db.update(issueAccessGrants).set({ revokedAt: new Date() }).where(eq(issueAccessGrants.id, grant!.id));
    for (let i = 0; i < 2; i++) {
      const event = await deliver(f, owners, all);
      for (const client of guests) expect(got(client, event)).toBe(false);
    }
  }, 120_000);

  it("stops an agent key's sockets at the next run event after the key is revoked", async () => {
    const f = await fixture();
    const token = await f.agentKey(f.reader, f.owner);
    const revoked = await Promise.all([f.connect("agent_key", token), f.connect("agent_key", token)]);
    const staying = await Promise.all([f.connect("agent_key", await f.agentKey(f.reader, f.owner)), f.connect("session", f.owner)]);
    const all = [...revoked, ...staying];
    const first = await deliver(f, all, all);
    expect(revoked.every(c => got(c, first))).toBe(true);
    await db.update(agentApiKeys).set({ revokedAt: new Date() }).where(eq(agentApiKeys.id, f.keys.get(token)!));
    for (let i = 0; i < 2; i++) {
      const event = await deliver(f, staying, all);
      for (const client of revoked) expect(got(client, event)).toBe(false);
    }
  }, 120_000);
});
