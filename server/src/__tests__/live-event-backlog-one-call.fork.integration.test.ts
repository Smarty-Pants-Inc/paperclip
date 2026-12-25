// Fork-only: a server process whose cross-process live events back up asks its pages to read anew once, when the backlog
// is gone, not for every packet it has to drop. Real PostgreSQL, the real notification channel and the real receiver;
// the backlog is real too: the receiver waits for a row of a table that another connection holds locked.
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it, onTestFinished, vi } from "vitest";
import { sql } from "drizzle-orm";
import { createDb } from "@paperclipai/db";
import type { LiveEvent } from "@paperclipai/shared";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { encodeLiveEvent, packLiveEventBatch } from "../realtime/live-event-batch.js";
import { CROSS_PROCESS_LIVE_EVENT_TOPIC, registerCrossProcessLiveEvents } from "../realtime/cross-process-live-events.js";
import { sendCrossProcessWorkBatch, startCrossProcessWork } from "../services/cross-process-work.js";
import { publishLiveEvent } from "../services/live-events.js";

const PAGES = 3;
const OVER_THE_LIMIT = 200;
const LIMIT_BYTES = 1024 * 1024;

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a backlog of cross-process live events", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => { database = await startEmbeddedPostgresTestDatabase("live-event-backlog-"); }, 90_000);
  afterAll(async () => { await database?.cleanup(); });

  async function server() {
    const db = createDb(database.connectionString), other = createDb(database.connectionString, { maxConnections: 1 });
    const stopWork = await startCrossProcessWork(db, database.connectionString);
    const bus = registerCrossProcessLiveEvents(db);
    const companyId = randomUUID(), publisher = randomUUID();
    const calls = Array<number>(PAGES).fill(0), received: LiveEvent[] = [];
    const leave = calls.map((_, page) => bus.subscribe(companyId, event => { if (!page) received.push(event); }, () => { calls[page]! += 1; }));
    onTestFinished(async () => {
      for (const off of leave) off();
      await bus.stop();
      await stopWork();
      await other.$client.end({ timeout: 0 });
      await db.$client.end({ timeout: 0 });
    });
    await bus.ready;
    let sequence = 0;
    // One packet of another process, as that process packs it.
    const packet = (type: LiveEvent["type"], payload: Record<string, unknown>) => packLiveEventBatch(publisher, ++sequence, [encodeLiveEvent(["f",
      { id: sequence, companyId, type, createdAt: new Date().toISOString(), payload }])!]).packets[0]!;
    const send = (packets: string[]) => sendCrossProcessWorkBatch(db, CROSS_PROCESS_LIVE_EVENT_TOPIC, packets);
    const text = (seq: number) => packet("heartbeat.run.log", { seq, chunk: "x".repeat(6_000) });
    const arrives = async () => { const marker = randomUUID(); await send([packet("heartbeat.run.activity", { marker })]);
      await vi.waitFor(() => expect(received.some(event => event.payload.marker === marker)).toBe(true), { timeout: 10_000 }); };
    /** One batch of several packets. */
    const batch = (parts: number) => { sequence += 1; return packLiveEventBatch(publisher, sequence, Array.from({ length: parts }, (_, seq) => encodeLiveEvent(["f",
      { id: sequence * 100 + seq, companyId, type: "heartbeat.run.log", createdAt: new Date().toISOString(), payload: { seq, chunk: "x".repeat(6_000) } }])!)).packets; };
    return { db, other, companyId, calls, received, packet, send, text, batch, arrives };
  }

  it(`asks each page once, whether it dropped one packet or ${OVER_THE_LIMIT}`, async () => {
    const page = await server();
    await page.arrives();
    const release = Promise.withResolvers<void>(), held = Promise.withResolvers<void>();
    const lock = page.other.transaction(async tx => {
      await tx.execute(sql`lock table heartbeat_runs in access exclusive mode`);
      held.resolve();
      await release.promise;
    });
    await held.promise;
    // The receiver looks this run's status up before it hands anything on, and everything after it waits.
    const first = page.packet("heartbeat.run.status", { runId: randomUUID(), status: "running" });
    const filler = page.text(0), needed = Math.ceil(LIMIT_BYTES / Buffer.byteLength(filler));
    await page.send([first]);
    // One send for each packet, as the other processes send them: the receiver gets them one by one.
    for (let seq = 0; seq < needed + OVER_THE_LIMIT; seq += 1) await page.send([seq ? page.text(seq) : filler]);
    release.resolve();
    await lock;
    await vi.waitFor(() => expect(Math.min(...page.calls)).toBeGreaterThan(0), { timeout: 10_000 });
    await page.arrives();
    expect(page.calls).toEqual(Array(PAGES).fill(1));
    // Nothing is dropped any more, and nobody is asked again.
    await page.send(Array.from({ length: 20 }, (_, seq) => page.text(1_000 + seq)));
    await page.arrives();
    expect(page.received.filter(event => Number(event.payload.seq) >= 1_000)).toHaveLength(20);
    expect(page.calls).toEqual(Array(PAGES).fill(1));
  }, 60_000);

  it("asks each page once for a batch whose beginning is missing, however many parts still come", async () => {
    const page = await server();
    await page.arrives();
    const parts = page.batch(12);
    expect(parts).toHaveLength(12);
    for (const part of parts.slice(2)) await page.send([part]);
    await page.arrives();
    expect(page.calls).toEqual(Array(PAGES).fill(1));
    for (const part of page.batch(12)) await page.send([part]);
    await page.arrives();
    expect(page.received.filter(event => event.type === "heartbeat.run.log")).toHaveLength(12);
    expect(page.calls).toEqual(Array(PAGES).fill(1));
  }, 60_000);

  it("asks each page once when this process's own send queue overflows ten times in a second", async () => {
    const page = await server();
    await page.arrives();
    const seen = () => page.received.filter(event => event.type === "heartbeat.run.log").length;
    for (let round = 1; round <= 10; round += 1) {
      const before = seen();
      // A state change is lost with the output around it, so the pages must be asked. What is left of the round still goes out.
      publishLiveEvent({ companyId: page.companyId, type: "activity.logged", payload: { action: "issue.comment_added", round } });
      for (let seq = 0; seq < 135; seq += 1) publishLiveEvent({ companyId: page.companyId, type: "heartbeat.run.log", payload: { round, seq, chunk: "x".repeat(8_192) } });
      await vi.waitFor(() => expect(seen()).toBeGreaterThan(before), { timeout: 5_000, interval: 10 });
    }
    await vi.waitFor(() => expect(Math.min(...page.calls)).toBeGreaterThan(0), { timeout: 5_000 });
    await page.arrives();
    expect(page.calls).toEqual(Array(PAGES).fill(1));
    // The queue keeps up again: a change after that reaches the pages by itself.
    publishLiveEvent({ companyId: page.companyId, type: "activity.logged", payload: { action: "issue.comment_added", round: 11 } });
    await vi.waitFor(() => expect(page.received.some(event => event.payload.round === 11)).toBe(true), { timeout: 5_000 });
    expect(page.calls).toEqual(Array(PAGES).fill(1));
  }, 60_000);

  it("tells the pages of a lost comment while another company's output keeps filling every batch", async () => {
    const page = await server(), other = randomUUID();
    await page.arrives();
    const before = [...page.calls];
    const log = (chunk: string) => publishLiveEvent({ companyId: other, type: "heartbeat.run.log", payload: { chunk } });
    const chunk = "x".repeat(6_400), large = "y".repeat(6_730);
    // The queue overflows with the comment in it. After that, each second, more output than the queue holds, and at the tick
    // exactly as much as one batch takes.
    publishLiveEvent({ companyId: page.companyId, type: "activity.logged", payload: { action: "issue.comment_added" } });
    for (let second = 0; second < 5; second += 1) {
      const started = performance.now();
      for (let index = 0; index < 165; index += 1) log(chunk);
      await new Promise(resolve => setTimeout(resolve, Math.max(0, started + 935 - performance.now())));
      for (let index = 0; index < 32; index += 1) log(large);
      await new Promise(resolve => setTimeout(resolve, 150));
    }
    const during = page.calls.map((calls, index) => calls - before[index]!);
    console.log("lost comment", JSON.stringify({ during }));
    expect(during, "calls while the output goes on").toEqual(Array(PAGES).fill(1));
  }, 30_000);
});
