// Fork-only: the cross-process live event flush belongs to no run API call. Real PostgreSQL with every migration, the
// real publisher and receiver, a real listener on a second connection, a real HTTP server with the real run call
// admission and request fence, and a TCP relay in front of the publisher's connections. The relay reads the PostgreSQL
// protocol, so it counts every statement the publisher really sends, and it can hold one live event send open.
// A flush whose timer starts inside a fenced call must still cost one statement, hold no lock on
// native_run_finalizations, and reach the listener when another call's lease is lost.
import { createConnection, createServer, type Socket } from "node:net";
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import express from "express";
import { afterEach, beforeEach, describe, expect, it, onTestFinished } from "vitest";
import { createDb, nativeRunFinalizations } from "@paperclipai/db";
import { DATABASE_WORK_CHANNEL } from "@paperclipai/db/work-signals";
import type { LiveEvent } from "@paperclipai/shared";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { createPaperclipHttpServer } from "../http/server.js";
import { idleAdmissionMiddleware, trackIdleRequestHandlers } from "../middleware/idle-admission.js";
import { CROSS_PROCESS_LIVE_EVENT_TOPIC, registerCrossProcessLiveEvents } from "../realtime/cross-process-live-events.js";
import { currentControllerBootId, currentProcessSpaceHash } from "../services/controller-process-identity.js";
import { startCrossProcessWork } from "../services/cross-process-work.js";
import { publishLiveEvent } from "../services/live-events.js";
import { bindNativeExecutionLease, markNativeExecutionLeaseReleased, setNativeExecutionActive } from "../services/native-runtime/native-active-runs.js";
import { createPostgresProtocolObserver } from "./helpers/maintenance/postgres-proxy.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./helpers/native-restart.js";

type Wire = [number, string, number, number, number, unknown[]];

// A hang guard, far above the milliseconds each wait normally takes: a wait that never ends fails with what it waited for.
const HANG_GUARD_MS = 15_000;

// Wake a waiter each time something arrives; nobody sleeps or polls.
function arrivals() {
  const waiters = new Set<() => void>();
  return {
    fire() { for (const waiter of [...waiters]) waiter(); },
    until(condition: () => boolean, what: string) {
      return new Promise<void>((resolve, reject) => {
        const guard = AbortSignal.timeout(HANG_GUARD_MS);
        const stop = () => { waiters.delete(check); guard.removeEventListener("abort", expire); };
        const expire = () => { stop(); reject(new Error(`gave up waiting for ${what}`)); };
        const check = () => { if (condition()) { stop(); resolve(); } };
        guard.addEventListener("abort", expire, { once: true });
        waiters.add(check);
        check();
      });
    },
  };
}

// A relay in front of the publisher's connections. It forwards every byte and records each statement the database
// receives. It can also hold the next live event send: the database sees nothing of it, and nothing after it on that
// connection, until the hold is released.
async function startRelay(databaseUrl: string, seen: ReturnType<typeof arrivals>) {
  const upstream = new URL(databaseUrl);
  const sockets = new Set<Socket>();
  const statements: string[] = [];
  let holdNext: PromiseWithResolvers<{ release: () => void }> | undefined;
  const server = createServer(client => {
    const target = createConnection({ host: upstream.hostname, port: Number(upstream.port) || 5432 });
    const observer = createPostgresProtocolObserver(query => { statements.push(query.sql.trim()); seen.fire(); });
    const forward = (chunk: Buffer) => { observer.frontend(chunk); target.write(chunk); };
    let held: Buffer[] | undefined;
    const close = () => { client.destroy(); target.destroy(); };
    for (const socket of [client, target]) { sockets.add(socket); socket.on("error", close); socket.on("close", () => { sockets.delete(socket); close(); }); }
    client.on("data", chunk => {
      if (held) { held.push(chunk); return; }
      // The driver sends the statement text and its parameters in separate writes. Hold at the parameters.
      if (holdNext && chunk.includes(DATABASE_WORK_CHANNEL) && chunk.includes("live-events")) {
        const buffered = held = [chunk];
        const armed = holdNext;
        holdNext = undefined;
        armed.resolve({ release() { held = undefined; for (const pending of buffered) forward(pending); } });
        return;
      }
      forward(chunk);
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
    statements,
    // Resolves with the release once the next live event send has reached the relay and is held there.
    holdNextLiveEventSend() {
      holdNext = Promise.withResolvers();
      return holdNext.promise;
    },
    async stop() {
      for (const socket of sockets) socket.destroy();
      await new Promise<void>(resolve => server.close(() => resolve()));
    },
  };
}

describeEmbeddedPostgres("a live event flush started inside a fenced run API call", () => {
  const fixture = nativeRestartFixture();
  let previousSecret: string | undefined;
  beforeEach(() => {
    previousSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
  });
  afterEach(() => {
    if (previousSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = previousSecret;
  });

  // The publisher and a listener on another connection, and a native run whose API calls carry the real fence.
  async function scene(label: string) {
    const { companyId, agentId, temporary } = fixture.current;
    const direct = temporary.connectionString;
    const seen = arrivals();
    const relay = await startRelay(direct, seen);
    const db = createDb(relay.url);
    const listener = createDb(direct, { maxConnections: 1 });
    const packets: Wire[] = [];
    await listener.$client.listen(DATABASE_WORK_CHANNEL, payload => {
      const notification = JSON.parse(payload) as { topic: string; hints?: string[] };
      if (notification.topic !== CROSS_PROCESS_LIVE_EVENT_TOPIC) return;
      for (const packet of notification.hints ?? []) packets.push(JSON.parse(packet) as Wire);
      seen.fire();
    });
    const stopWork = await startCrossProcessWork(db, direct);
    const bus = registerCrossProcessLiveEvents(db);
    const events: LiveEvent[] = [];
    let resyncs = 0;
    const unsubscribe = bus.subscribe(companyId, event => { events.push(event); seen.fire(); }, () => { resyncs++; });

    // The run: its lease row, and the lease this controller holds for it, as a native run has them.
    const { db: admin, runId } = await fixture.seedRun(label);
    const leaseOwner = `native-execution:${label}`;
    await admin.update(nativeRunFinalizations).set({ controllerBootId: currentControllerBootId(), controllerGeneration: 1,
      controllerHostHash: currentProcessSpaceHash(), controllerPid: 2_147_000_000, controllerProcessStartedAt: new Date(0),
      leaseOwner, leaseExpiresAt: new Date(Date.now() + 600_000),
    }).where(eq(nativeRunFinalizations.runId, runId));
    setNativeExecutionActive(runId, true);
    bindNativeExecutionLease({ runId, companyId, leaseOwner, controllerGeneration: 1 });

    // One API route that publishes a live event inside the call, as a run's API calls do, and stays open until released.
    const inCall = Promise.withResolvers<LiveEvent>();
    const leave = Promise.withResolvers<void>();
    const app = express();
    app.use(idleAdmissionMiddleware);
    app.post("/api/publish-in-call", async (_req, res) => {
      inCall.resolve(publishLiveEvent({ companyId, type: "heartbeat.run.activity", payload: { runId, marker: "in-call" } }));
      await leave.promise;
      res.status(204).end();
    });
    trackIdleRequestHandlers(app);
    const server = createPaperclipHttpServer(app, { apiUrl: "http://127.0.0.1" });
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    const { port } = server.address() as { port: number };
    const token = createLocalAgentJwt(agentId, companyId, "paperclip_runner", runId)!;

    onTestFinished(async () => {
      leave.resolve();
      server.closeAllConnections();
      await new Promise<void>(resolve => server.close(() => resolve()));
      setNativeExecutionActive(runId, false, companyId);
      unsubscribe();
      await bus.stop();
      await stopWork();
      await listener.$client.end({ timeout: 0 });
      await db.$client.end({ timeout: 0 });
      await relay.stop();
    });
    await bus.ready;
    const sent = () => events.map(event => event.id);
    return {
      relay, packets, events, seen, sent, runId, entryCount: () => packets.reduce((total, packet) => total + packet[5].length, 0), direct, resyncs: () => resyncs,
      // The run's API call: publishes inside the call, then stays open until leaveCall.
      startCall() {
        const response = fetch(`http://127.0.0.1:${port}/api/publish-in-call`, { method: "POST",
          headers: { authorization: `Bearer ${token}`, "x-paperclip-run-id": runId } });
        // The response only ends the call. A test that ends while the call is open does not wait for it.
        response.catch(() => undefined);
        return inCall.promise.then(event => ({ event, response }));
      },
      leaveCall() { leave.resolve(); },
      // This controller gives up the run's lease (a stop, a takeover or a hand-over): every call of the run is aborted.
      releaseLease() { markNativeExecutionLeaseReleased({ companyId, runId }); },
      // An event of another run: published by that run's own work, outside this run's call.
      publishOtherRun() {
        return publishLiveEvent({ companyId, type: "heartbeat.run.activity", payload: { runId: randomUUID(), marker: "other-run" } });
      },
      // The statements the publisher sent from `since` on.
      statementsSince(since: number) { return relay.statements.slice(since); },
      // True when a second connection cannot take the run's lease row for update right now.
      async leaseRowIsLocked() {
        const probe = createDb(direct, { maxConnections: 1 });
        try {
          await probe.$client.begin(async tx => { await tx`select 1 from native_run_finalizations where run_id = ${runId} for update nowait`; });
          return false;
        } catch (error) {
          if ((error as { code?: string }).code === "55P03") return true;
          throw error;
        } finally { await probe.$client.end({ timeout: 0 }); }
      },
    };
  }

  const touchesLeaseRow = (statement: string) => statement.includes("native_run_finalizations");

  it("sends the flush as one statement and holds no lock on the lease row", async () => {
    const page = await scene("FLUSH-1");
    const since = page.relay.statements.length;
    const held = page.relay.holdNextLiveEventSend();
    const { event } = await page.startCall();
    const send = await held;
    // The flush is on its way, its send not yet delivered: a transaction around it would still hold its locks.
    const locked = await page.leaseRowIsLocked();
    send.release();
    await page.seen.until(() => page.events.some(received => received.id === event.id) && page.packets.length >= 1, "the flushed event, at the receiver and at the listener");
    const flush = page.statementsSince(since);
    page.leaveCall();
    expect(flush.filter(touchesLeaseRow)).toEqual([]);
    expect(flush).toHaveLength(1);
    expect(locked).toBe(false);
    expect(page.packets).toHaveLength(1);
    expect(page.resyncs()).toBe(0);
  }, 60_000);

  it("sends a flush that no call is part of as one statement", async () => {
    const page = await scene("FLUSH-2");
    const since = page.relay.statements.length;
    const held = page.relay.holdNextLiveEventSend();
    const event = page.publishOtherRun();
    const send = await held;
    const locked = await page.leaseRowIsLocked();
    send.release();
    await page.seen.until(() => page.events.some(received => received.id === event.id) && page.packets.length >= 1, "the flushed event, at the receiver and at the listener");
    expect(page.statementsSince(since)).toHaveLength(1);
    expect(locked).toBe(false);
  }, 60_000);

  // The call's lease is taken over while it is open: another controller holds the row, then changes its owner.
  async function leaseLostWhileTheCallIsOpen(page: Awaited<ReturnType<typeof scene>>) {
    const takeover = createDb(page.direct, { maxConnections: 1 });
    const locked = Promise.withResolvers<void>(), commit = Promise.withResolvers<void>();
    const taken = takeover.$client.begin(async tx => {
      await tx`select 1 from native_run_finalizations where run_id = ${page.runId} for update`;
      locked.resolve();
      await commit.promise;
      await tx`update native_run_finalizations set lease_owner = 'native-execution:takeover' where run_id = ${page.runId}`;
    });
    onTestFinished(async () => { commit.resolve(); await taken.catch(() => undefined); await takeover.$client.end({ timeout: 0 }); });
    await locked.promise;
    const checks = () => page.relay.statements.filter(statement => statement.includes("native_run_finalizations") && statement.includes("for share")).length;
    const { event: inside, response } = await page.startCall();
    const other = page.publishOtherRun();
    // Wait for the flush to reach the database (it needs the lease row), or to be delivered without it.
    const delivered = () => page.sent().includes(inside.id) && page.sent().includes(other.id);
    await page.seen.until(() => delivered() || checks() >= 1, "the flush to reach the database");
    commit.resolve();
    // The owner change is committed from here on: the call's lease is lost in the database, and the call is still open.
    await taken;
    // An event of another run, published after the lease was lost. Only this one proves delivery without that lease.
    const after = page.publishOtherRun();
    const all = [inside.id, other.id, after.id];
    const deliveredAll = () => all.every(id => page.sent().includes(id));
    // Wait for the delivery, or for three more tries of the flush with the lease gone. The call is still open.
    const at = checks();
    await page.seen.until(() => deliveredAll() || checks() >= at + 3, "the events, or three more tries of the flush");
    return { all, response, deliveredAll, deliveredWhileOpen: [...page.sent()] };
  }

  it("delivers the other run's event, in order, while the call's lease is lost and the call is still open", async () => {
    const page = await scene("LOST-1");
    const lost = await leaseLostWhileTheCallIsOpen(page);
    expect(lost.deliveredWhileOpen).toEqual(lost.all);
    page.leaveCall();
    expect(page.resyncs()).toBe(0);
  }, 60_000);

  it("loses no event and keeps the order after the call whose lease was lost has ended", async () => {
    const page = await scene("LOST-2");
    const lost = await leaseLostWhileTheCallIsOpen(page);
    page.leaveCall();
    // The call is over when its own response has ended.
    await lost.response;
    // One more event of another run, published after the call ended. It goes through the same publisher connection, behind
    // every earlier packet. Once it is at the listener, no earlier packet is still on its way, repeated or not.
    const last = page.publishOtherRun();
    const everything = [...lost.all, last.id];
    const lastRunId = (last.payload as { runId: string }).runId;
    await page.seen.until(() => JSON.stringify(page.packets).includes(lastRunId) && everything.every(id => page.sent().includes(id)),
      "the last event at the listener, and every event at the receiver");
    expect(page.sent()).toEqual(everything);
    expect(page.entryCount()).toBe(everything.length);
    const sequences = page.packets.map(packet => packet[2]);
    expect(new Set(sequences).size).toBe(sequences.length);
    expect(page.resyncs()).toBe(0);
  }, 60_000);

  it("delivers the other run's events, in order, after the call's lease is released and the call is aborted", async () => {
    const page = await scene("LOST-3");
    const { event: inside, response } = await page.startCall();
    const other = page.publishOtherRun();
    page.releaseLease();
    page.leaveCall();
    await response;
    // The call is over. Another run's work publishes after it.
    const later = page.publishOtherRun();
    const all = [inside.id, other.id, later.id];
    await page.seen.until(() => all.every(id => page.sent().includes(id)), "the events of the aborted call, of another run, and a later one");
    expect(page.sent()).toEqual(all);
    expect(page.resyncs()).toBe(0);
  }, 60_000);
});
