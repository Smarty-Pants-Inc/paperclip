// test-budget:allow-standalone-db: fork-only caught RED (live delivery read sets); live-event-delivery.test.ts is an upstream file that fork cases may not extend
// Fork-only: a page socket's queued live events share one permission read set (at most 100 events, all
// queued before the set opened) with no 250 ms limit. Real PostgreSQL, the real WebSocket server and the
// real delivery queue: a revocation still stops every event queued after it, per-socket order holds across
// sets, and permission reads per frame fall as the queue grows, even when each read is slow.
import { once } from "node:events";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { WebSocket } from "ws";
import { afterAll, beforeAll, describe, expect, it, onTestFinished, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues, projects } from "@paperclipai/db";
import type { LiveEvent } from "@paperclipai/shared";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createLiveEventDelivery, sharedDeliveryRead } from "../realtime/live-event-delivery.js";
import { CROSS_PROCESS_LIVE_EVENT_TOPIC, registerCrossProcessLiveEvents } from "../realtime/cross-process-live-events.js";
import { publishCrossProcessWorkBatch, startCrossProcessWork } from "../services/cross-process-work.js";
import { setupLiveEventsWebSocketServer } from "../realtime/live-events-ws.js";
import { publishLiveEvent } from "../services/live-events.js";
import { idleWorkSnapshot, subscribeIdleWorkSettled } from "../services/task-admission.js";

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("live delivery: batched permission reads", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("live-delivery-batched-reads-");
    db = createDb(database.connectionString);
  }, 90_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await database?.cleanup();
  });

  it("cross-process gaps refresh only companies that lost state, including across repeated overflows", async () => {
    const stop = await startCrossProcessWork(db, database.connectionString);
    const bus = registerCrossProcessLiveEvents(db);
    const a = randomUUID(), b = randomUUID(), quiet = randomUUID();
    const gaps: string[] = [];
    const companies = [a, b, quiet];
    const unsubscribe = companies.map(id => bus.subscribe(id, () => {}, () => gaps.push(id)));
    onTestFinished(async () => {
      for (const off of unsubscribe) off();
      await bus.stop();
      await stop();
    });
    await bus.ready;

    // Cross the byte limit before the first flush, without a timer or a blocked database.
    const overflow = () => {
      const chunk = "x".repeat(8192);
      for (let seq = 0; seq < 130; seq++) publishLiveEvent({ companyId: a, type: "heartbeat.run.log", payload: { seq, chunk } });
    };
    // A receipt on every company lane proves the earlier events reached the receiver.
    const drain = () => Promise.all(companies.map(companyId => {
      const received = Promise.withResolvers<void>();
      const marker = publishLiveEvent({ companyId, type: "heartbeat.run.activity", payload: {} });
      const off = bus.subscribe(companyId, event => {
        if (event.id === marker.id) { off(); received.resolve(); }
      }, () => {});
      return received.promise;
    }));

    overflow();
    await drain();
    expect.soft(gaps.splice(0)).toEqual([]);

    // The lost runner activity activates a task panel, even if no other state changes follow it.
    const eventType = "runtime.activity.recorded";
    publishLiveEvent({ companyId: b, type: "heartbeat.run.event", payload: {
      issueId: randomUUID(), runId: randomUUID(), agentId: randomUUID(), seq: 1, eventType,
      payload: { prpEvent: { eventType, sourceKind: "runner", payload: { namespace: "test", activityKey: "open" } } },
    } });
    overflow();
    await drain();
    // The pages are told once the queue has kept up for a moment.
    await vi.waitFor(() => expect(gaps.length).toBeGreaterThan(0), { timeout: 5_000 });
    expect.soft(gaps.splice(0)).toEqual([b]);

    publishLiveEvent({ companyId: b, type: "activity.logged", payload: { action: "issue.comment_added" } });
    overflow();
    overflow();
    await drain();
    // The pages are told once the queue has kept up for a moment.
    await vi.waitFor(() => expect(gaps.length).toBeGreaterThan(0), { timeout: 5_000 });
    expect.soft(gaps.splice(0)).toEqual([b]);

    // An older publisher cannot say which companies lost events.
    const packet = JSON.stringify([1, randomUUID(), 1, 0, 1, [["g"]]]);
    await db.transaction(tx => publishCrossProcessWorkBatch(tx, CROSS_PROCESS_LIVE_EVENT_TOPIC, [packet]));
    await drain();
    expect(gaps.sort()).toEqual(companies.sort());
  });

  async function settled() {
    if (idleWorkSnapshot().active) {
      await new Promise<void>(resolve => { const off = subscribeIdleWorkSettled(() => { off(); resolve(); }); });
    }
  }

  async function companyWithPage(runCount: number) {
    const companyId = randomUUID(), viewer = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Batched reads", issuePrefix: `B${companyId.slice(0, 6)}`.toUpperCase() });
    await db.insert(authUsers).values({ id: viewer, name: "Viewer", email: `${viewer}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: viewer, membershipRole: "viewer", status: "active" });
    const [project] = await db.insert(projects).values({ companyId, name: "Live" }).returning({ id: projects.id });
    const [agent] = await db.insert(agents).values({ companyId, name: "Streamer", adapterType: "process" }).returning({ id: agents.id });
    const runIds: string[] = [];
    for (let i = 0; i < runCount; i++) {
      const issueId = randomUUID();
      await db.insert(issues).values({ id: issueId, companyId, title: `Task ${i}`, projectId: project.id });
      const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId: agent.id, issueId, scopeKind: "issue", status: "running" }).returning({ id: heartbeatRuns.id });
      runIds.push(run.id);
    }
    const server = createServer();
    const wss = setupLiveEventsWebSocketServer(server, db, {
      deploymentMode: "authenticated",
      resolveSessionFromHeaders: async headers => headers.get("x-fixture-session") === viewer
        ? { user: { id: viewer }, session: { id: randomUUID(), userId: viewer } } as never : null,
    });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    const socket = new WebSocket(`ws://127.0.0.1:${(server.address() as AddressInfo).port}/api/companies/${companyId}/events/ws`,
      { headers: { "x-fixture-session": viewer, origin: `http://127.0.0.1:${(server.address() as AddressInfo).port}` } });
    const received: LiveEvent[] = [];
    socket.on("message", bytes => received.push(JSON.parse(bytes.toString())));
    await once(socket, "open");
    const subscribed = once(socket, "message");
    socket.send(JSON.stringify({ type: "live.interests", version: 1, revision: 1, runIds }));
    await subscribed;
    onTestFinished(async () => {
      socket.terminate();
      await new Promise<void>(resolve => (wss as unknown as { close(cb: () => void): void }).close(resolve));
      await new Promise<void>(resolve => server.close(() => resolve()));
    });
    const publish = (index: number) => publishLiveEvent({ companyId, type: "heartbeat.run.event", payload: {
      runId: runIds[index % runIds.length], agentId: agent.id, seq: index, eventType: "assistant", message: `frame ${index}` } });
    const drained = async () => {
      await settled();
      const pong = once(socket, "pong"); socket.ping(); await pong;
      await settled();
    };
    return { companyId, viewer, runIds, received, publish, drained };
  }

  it("never delivers an event queued after the viewer's membership is revoked", async () => {
    const page = await companyWithPage(3);
    const before = Array.from({ length: 40 }, (_, index) => page.publish(index));
    await db.update(companyMemberships).set({ status: "suspended" }).where(eq(companyMemberships.principalId, page.viewer));
    const after = Array.from({ length: 40 }, (_, index) => page.publish(100 + index));
    await page.drained();
    const ids = new Set(page.received.map(event => event.id));
    expect(after.filter(event => ids.has(event.id))).toEqual([]);
    // Events queued before the revocation may still arrive: at most one read set of 100.
    expect(before.filter(event => ids.has(event.id)).length).toBeLessThanOrEqual(100);
    // Control: while the viewer is a member, the same page does get its events.
    const other = await companyWithPage(3), live = Array.from({ length: 10 }, (_, index) => other.publish(index));
    await other.drained();
    expect(live.every(event => other.received.some(got => got.id === event.id)), "a member still gets them").toBe(true);
    process.stdout.write(`SEEN after the revocation: 0 of ${after.length}; before it: ${before.filter(event => ids.has(event.id)).length} of ${before.length}\n`);
  });

  it("keeps each page's order across read sets", async () => {
    const page = await companyWithPage(5);
    const published = Array.from({ length: 350 }, (_, index) => page.publish(index));
    await page.drained();
    const frames = page.received.filter(event => event.type === "heartbeat.run.event");
    expect(frames.map(event => event.id)).toEqual(published.map(event => event.id));
  });

  it("makes fewer permission reads per frame as the queue grows, even when each read takes longer than 250 ms", async () => {
    let reads = 0;
    const slowRead = async () => { reads += 1; await db.execute(sql`select pg_sleep(0.3)`); return true; };
    const frames: number[] = [];
    const delivery = createLiveEventDelivery({
      socket: { readyState: 1, bufferedAmount: 0, close() {}, send(data: string, callback?: (error?: Error) => void) {
        frames.push(JSON.parse(data).payload.seq); callback?.();
      } },
      authorize: async (event, set) => (await sharedDeliveryRead(set, "permission", slowRead)) ? event : null,
      decorate: async event => event,
      onError: error => { throw error; },
    });
    const event = (seq: number): LiveEvent => ({ id: seq, companyId: "company", type: "heartbeat.run.log",
      createdAt: new Date().toISOString(), payload: { runId: "run-1", agentId: "agent", seq, chunk: "output" } });
    const until = async (count: number) => { while (frames.length < count) await new Promise(resolve => setTimeout(resolve, 10)); };
    // One event at a time: every frame needs its own read.
    for (let seq = 1; seq <= 3; seq++) { delivery.enqueue(event(seq)); await until(seq); }
    expect(reads).toBe(3);
    // A burst of 60: the first event starts draining alone; one read set then covers
    // the other 59, although each read takes 300 ms.
    reads = 0;
    for (let seq = 4; seq <= 63; seq++) delivery.enqueue(event(seq));
    await until(63);
    expect(reads).toBe(2);
    // A burst of 150: the first alone, then the 100-event limit splits the other 149.
    reads = 0;
    for (let seq = 64; seq <= 213; seq++) delivery.enqueue(event(seq));
    await until(213);
    expect(reads).toBe(3);
    expect(frames).toEqual(Array.from({ length: 213 }, (_, index) => index + 1));
    delivery.dispose();
  }, 30_000);
});
