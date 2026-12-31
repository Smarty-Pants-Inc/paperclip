// Fork-only: the cross-process live event publisher sends each flush, and its own announcement, as one
// autocommit statement, not BEGIN, one pg_notify statement and COMMIT. Real PostgreSQL with every migration, the real
// publisher and receiver, a real listener on a second connection, and a TCP relay in front of the publisher's
// connections. The relay reads the PostgreSQL protocol, so it counts every statement the publisher really sends
// (BEGIN and COMMIT included), and it can cut one send. A batch that splits into several packets is still one
// statement and arrives whole, in order, with no resync; a send that fails is retried and arrives once, in order.
import { createConnection, createServer, type Socket } from "node:net";
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it, onTestFinished } from "vitest";
import { createDb } from "@paperclipai/db";
import { DATABASE_WORK_CHANNEL } from "@paperclipai/db/work-signals";
import type { LiveEvent } from "@paperclipai/shared";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createPostgresProtocolObserver } from "./helpers/maintenance/postgres-proxy.js";
import { CROSS_PROCESS_LIVE_EVENT_TOPIC, registerCrossProcessLiveEvents } from "../realtime/cross-process-live-events.js";
import { startCrossProcessWork } from "../services/cross-process-work.js";
import { publishLiveEvent } from "../services/live-events.js";

type Wire = [number, string, number, number, number, unknown[]];

// A relay in front of the publisher's connections. It forwards every byte and records each statement the database
// receives, except that it can cut the connection instead of forwarding the next live event send, before the
// database has seen it.
async function startRelay(databaseUrl: string) {
  const upstream = new URL(databaseUrl);
  const sockets = new Set<Socket>();
  const statements: string[] = [];
  // Bind messages that carry live event packets: one for each statement that sends a batch, however many packets it holds.
  let liveEventSends = 0;
  // Bind messages that carry the publisher's announcement (startup, heartbeat, departure): one for each statement that sends one.
  let presenceSends = 0;
  let cutNext = false;
  let cuts = 0;
  const cutWaiters: Array<() => void> = [];
  const server = createServer(client => {
    const target = createConnection({ host: upstream.hostname, port: Number(upstream.port) || 5432 });
    const observer = createPostgresProtocolObserver(query => statements.push(query.sql.trim()));
    let framed = Buffer.alloc(0), starting = true;
    // Split the stream into messages (the first one has no type byte) and count the Bind messages of live event sends,
    // also when a large one arrives in several writes.
    const countSends = (chunk: Buffer) => {
      framed = Buffer.concat([framed, chunk]);
      for (;;) {
        const offset = starting ? 0 : 1;
        if (framed.length < offset + 4) return;
        const total = offset + framed.readInt32BE(starting ? 0 : 1);
        if (framed.length < total) return;
        if (!starting && framed[0] === 0x42 && framed.subarray(0, total).includes("live-events")) liveEventSends++;
        if (!starting && framed[0] === 0x42 && framed.subarray(0, total).includes("live-event-publishers")) presenceSends++;
        framed = framed.subarray(total);
        starting = false;
      }
    };
    const close = () => { client.destroy(); target.destroy(); };
    for (const socket of [client, target]) { sockets.add(socket); socket.on("error", close); socket.on("close", () => { sockets.delete(socket); close(); }); }
    client.on("data", chunk => {
      // The driver sends the statement text and its parameters in separate writes. Cut at the parameters.
      if (cutNext && chunk.includes(DATABASE_WORK_CHANNEL) && chunk.includes("live-events")) {
        cutNext = false;
        cuts++;
        close();
        for (const waiter of cutWaiters.splice(0)) waiter();
        return;
      }
      observer.frontend(chunk);
      countSends(chunk);
      target.write(chunk);
    });
    target.on("data", chunk => client.write(chunk));
  });
  await new Promise<void>((resolve, reject) => { server.once("error", reject); server.listen(0, "127.0.0.1", resolve); });
  const { port } = server.address() as { port: number };
  const url = new URL(databaseUrl);
  url.hostname = "127.0.0.1";
  url.port = String(port);
  url.searchParams.set("sslmode", "disable");
  return {
    url: url.toString(),
    get cuts() { return cuts; },
    get liveEventSends() { return liveEventSends; },
    get presenceSends() { return presenceSends; },
    statements,
    cutNextLiveEventSend() { cutNext = true; return new Promise<void>(resolve => { cutWaiters.push(resolve); }); },
    async stop() {
      for (const socket of sockets) socket.destroy();
      await new Promise<void>(resolve => server.close(() => resolve()));
    },
  };
}

// Wake a waiter each time something arrives; nobody sleeps or polls.
function arrivals() {
  const waiters = new Set<() => void>();
  return {
    fire() { for (const waiter of [...waiters]) waiter(); },
    until(condition: () => boolean) {
      return new Promise<void>(resolve => {
        const check = () => { if (condition()) { waiters.delete(check); resolve(); } };
        waiters.add(check);
        check();
      });
    },
  };
}

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("live event publication: one statement for each flush", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("live-event-publication-");
  }, 90_000);
  afterAll(async () => { await database?.cleanup(); });

  async function publisher() {
    const relay = await startRelay(database.connectionString);
    const db = createDb(relay.url);
    // The listener a second process would hold: its own connection, straight to the database.
    const listener = createDb(database.connectionString, { maxConnections: 1 });
    const packets: Wire[] = [];
    const seen = arrivals();
    await listener.$client.listen(DATABASE_WORK_CHANNEL, payload => {
      const notification = JSON.parse(payload) as { topic: string; hints?: string[] };
      if (notification.topic !== CROSS_PROCESS_LIVE_EVENT_TOPIC) return;
      for (const packet of notification.hints ?? []) packets.push(JSON.parse(packet) as Wire);
      seen.fire();
    });
    const stopWork = await startCrossProcessWork(db, database.connectionString);
    const bus = registerCrossProcessLiveEvents(db);
    const companyId = randomUUID();
    const events: LiveEvent[] = [];
    let resyncs = 0;
    const unsubscribe = bus.subscribe(companyId, event => { events.push(event); seen.fire(); }, () => { resyncs++; });
    onTestFinished(async () => {
      unsubscribe();
      await bus.stop();
      await stopWork();
      await listener.$client.end({ timeout: 0 });
      await db.$client.end({ timeout: 0 });
      await relay.stop();
    });
    await bus.ready;
    // Everything the publisher sent from its first connection until its startup announcement was confirmed.
    const startup = { statements: [...relay.statements], presenceSends: relay.presenceSends };
    const log = (type: LiveEvent["type"], payload: Record<string, unknown>) => publishLiveEvent({ companyId, type, payload });
    return { relay, bus, startup, packets, events, seen, log, resyncs: () => resyncs };
  }

  // What the publisher sent while `action` ran. A flush, and the announcement, must each be one pg_notify statement:
  // no BEGIN before it and no COMMIT after it. A batch of several packets must also be one statement, not one for each packet.
  async function sentDuring(page: Awaited<ReturnType<typeof publisher>>, action: () => Promise<void>) {
    const before = page.relay.statements.length, sendsBefore = page.relay.liveEventSends;
    await action();
    return { statements: page.relay.statements.slice(before), liveEventSends: page.relay.liveEventSends - sendsBefore };
  }
  function expectOneStatementEach(sent: { statements: string[]; liveEventSends: number }) {
    const publications = sent.statements.filter(statement => statement.includes("pg_notify")).length;
    expect(publications).toBeGreaterThanOrEqual(1);
    expect(sent.statements).toHaveLength(publications);
    // One flush in the window, and it is one statement. The announcement has its own topic.
    expect(sent.liveEventSends).toBe(1);
  }

  it("sends a flush as one statement, and the listener gets the event", async () => {
    const page = await publisher();
    let sent!: LiveEvent;
    const wire = await sentDuring(page, async () => {
      sent = page.log("heartbeat.run.activity", { marker: "single" });
      await page.seen.until(() => page.packets.length >= 1 && page.events.some(event => event.id === sent.id));
    });
    expectOneStatementEach(wire);
    expect(page.packets).toHaveLength(1);
    expect(page.events.map(event => event.id)).toEqual([sent.id]);
    expect(page.resyncs()).toBe(0);
  }, 60_000);

  it("sends the startup announcement as one statement", async () => {
    const page = await publisher();
    // One announcement, and nothing in the startup wraps a statement in BEGIN and COMMIT.
    expect(page.startup.presenceSends).toBe(1);
    expect(page.startup.statements.filter(statement => /^(begin|commit)\b/i.test(statement))).toEqual([]);
    expect(page.startup.statements.filter(statement => statement.includes("pg_notify"))).toHaveLength(1);
  }, 60_000);

  it("sends the departure announcement as one statement", async () => {
    const page = await publisher();
    const presenceBefore = page.relay.presenceSends;
    const wire = await sentDuring(page, () => page.bus.stop());
    // Stopping sends one departure announcement: one pg_notify statement, with no BEGIN before it and no COMMIT after it.
    expect(page.relay.presenceSends - presenceBefore).toBe(1);
    expect(wire.statements).toHaveLength(1);
    expect(wire.statements[0]).toContain("pg_notify");
    expect(wire.liveEventSends).toBe(0);
  }, 60_000);

  it("keeps a batch that splits into several packets in one statement, delivered whole and in order", async () => {
    const page = await publisher();
    const big = "x".repeat(20_000);
    const sent: LiveEvent[] = [];
    const wire = await sentDuring(page, async () => {
      // Queued together before the first tick, so they leave as one batch.
      sent.push(page.log("heartbeat.run.activity", { marker: "before" }));
      sent.push(page.log("heartbeat.run.log", { marker: "large", chunk: big }));
      sent.push(page.log("heartbeat.run.activity", { marker: "after" }));
      // The receiver and the second listener are separate connections: wait for both to have the whole batch.
      await page.seen.until(() => page.events.length >= sent.length && page.packets.length > 0
        && page.packets.length === page.packets[0]![4]);
    });
    expectOneStatementEach(wire);
    // One batch: one sequence, packets 0..n-1 in order and more than one of them, each exactly once.
    const sequences = new Set(page.packets.map(packet => packet[2]));
    expect(sequences.size).toBe(1);
    expect(page.packets.length).toBeGreaterThan(1);
    expect(page.packets.map(packet => packet[3])).toEqual(page.packets.map((_, index) => index));
    expect(new Set(page.packets.map(packet => packet[4]))).toEqual(new Set([page.packets.length]));
    expect(page.events.map(event => event.id)).toEqual(sent.map(event => event.id));
    expect(page.events.map(event => (event.payload as { chunk?: string }).chunk)).toEqual([undefined, big, undefined]);
    expect(page.resyncs()).toBe(0);
  }, 60_000);

  it("retries a send that failed, and the packets arrive once, in order", async () => {
    const page = await publisher();
    const cut = page.relay.cutNextLiveEventSend();
    const first = page.log("heartbeat.run.activity", { marker: "first" });
    await cut;
    // The retry holds the first batch; an event queued meanwhile follows it.
    const second = page.log("heartbeat.run.activity", { marker: "second" });
    await page.seen.until(() => page.events.length >= 2 && page.packets.length >= 2);
    expect(page.relay.cuts).toBe(1);
    expect(page.events.map(event => event.id)).toEqual([first.id, second.id]);
    const sequences = page.packets.map(packet => packet[2]);
    expect(sequences).toEqual([...sequences].sort((left, right) => left - right));
    expect(new Set(sequences).size).toBe(sequences.length);
    expect(page.packets.map(packet => packet[3])).toEqual(page.packets.map(() => 0));
    expect(page.resyncs()).toBe(0);
  }, 60_000);
});
