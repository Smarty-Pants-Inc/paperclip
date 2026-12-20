import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { eq, sql } from "drizzle-orm";
import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns } from "@paperclipai/db";
import { appendHeartbeatRunEvent, appendHeartbeatRunEventBatch } from "../services/heartbeat-run-events.js";
import { publishRunSpanBatches } from "../services/heartbeat/run-span-index.js";
import { RUN_ACTIVITY_TOUCH_INTERVAL_MS } from "../services/run-activity-clock.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// A streamed answer reaches the server as batches of output events (the control plane flushes every
// 250 ms or 100 events). Each batch's append also updates the wide heartbeat_runs row, and updated_at is
// a key of two of its indexes. A running native run's output moves updated_at at most every
// RUN_ACTIVITY_TOUCH_INTERVAL_MS; run changes, turn ends, legacy runs and other statuses move it every time.
const support = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = support.supported ? describe : describe.skip;

const BATCHES = 10;
const BATCH = 20;
const SOURCE = "native-writer";

describeEmbeddedPostgres("run row versions written by streamed output batches", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb>;
  let writer: ReturnType<typeof createDb>;
  const companyId = "50000000-0000-4000-8000-000000000001";
  const agentId = "50000000-0000-4000-8000-000000000002";
  const runId = "50000000-0000-4000-8000-000000000003";

  const nativeEvent = (sourceSeq: number, forRun = runId) => ({
    companyId, agentId, runId: forRun, eventType: "item.delta", stream: "assistant", level: "info",
    payload: { prpEvent: { sourceSeq, delta: "x".repeat(40) } },
    nativeSource: { sourceInstanceId: SOURCE, sourceEventId: `${SOURCE}:${sourceSeq}`, sourceSeq, protocolSchemaVersion: 1,
      canonicalPayload: { sourceSeq, delta: "x".repeat(40) } },
  });
  /** The run table's counters as the writer's own connection last flushed them, and the WAL position. */
  const counters = async () => {
    await writer.execute(sql`select pg_stat_force_next_flush()`);
    await writer.execute(sql`select pg_stat_clear_snapshot()`);
    const [row] = await writer.execute<{ upd: string; hot: string; lsn: string }>(sql`
      select n_tup_upd::text as upd, n_tup_hot_upd::text as hot, pg_current_wal_insert_lsn()::text as lsn
      from pg_stat_user_tables where relname = 'heartbeat_runs'`);
    return { upd: Number(row!.upd), hot: Number(row!.hot), lsn: row!.lsn };
  };

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-run-row-writes-", { localOnly: true });
    db = createDb(temporary.connectionString);
    writer = createDb(temporary.connectionString, { maxConnections: 1, prepare: true });
    await db.insert(companies).values({ id: companyId, name: "Run row writes", issuePrefix: "RRW" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Streaming agent" });
    // The run streamed its first event already and holds a cursor, as a run in the middle of an answer does.
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", startedAt: new Date(),
      contextSnapshot: { issueId: null, note: "y".repeat(16_384) } });
    await appendHeartbeatRunEventBatch(writer, [nativeEvent(1)]);
  }, 60_000);

  afterAll(async () => {
    try {
      await db?.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.companyId, companyId));
      await db?.delete(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
    } finally {
      await writer?.$client.end({ timeout: 1 });
      await db?.$client.end({ timeout: 1 });
      await temporary?.cleanup();
    }
  });

  it("moves a running native run's updated_at from its output at most every RUN_ACTIVITY_TOUCH_INTERVAL_MS, and at once on a turn end", async () => {
    const start = Date.now();
    await db.update(heartbeatRuns).set({ updatedAt: new Date(start) }).where(eq(heartbeatRuns.id, runId));
    const stamp = async () => (await db.select({ at: heartbeatRuns.updatedAt }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, runId)))[0]!.at.getTime();
    vi.useFakeTimers({ toFake: ["Date"], now: start });
    try {
      const before = await counters();
      const started = process.hrtime.bigint();
      // Ten batches inside the interval, the last one at its very end: updated_at stays where it was.
      for (let batch = 0; batch < BATCHES; batch += 1) {
        vi.setSystemTime(start + Math.round((batch + 1) * RUN_ACTIVITY_TOUCH_INTERVAL_MS / BATCHES));
        const first = 2 + batch * BATCH;
        const receipts = await appendHeartbeatRunEventBatch(writer,
          Array.from({ length: BATCH }, (_, index) => nativeEvent(first + index)));
        expect(receipts.map(receipt => receipt.highestContiguousSourceSeq)).toEqual(Array.from({ length: BATCH }, (_, index) => first + index));
        expect(await stamp()).toBe(start);
      }
      const elapsedMs = Number(process.hrtime.bigint() - started) / 1e6;
      const after = await counters();
      const [wal] = await writer.execute<{ bytes: string }>(sql`select pg_wal_lsn_diff(${after.lsn}::pg_lsn, ${before.lsn}::pg_lsn)::text as bytes`);
      const updates = after.upd - before.upd, hot = after.hot - before.hot;
      console.log(`[run-row-writes] ${JSON.stringify({ batches: BATCHES, eventsPerBatch: BATCH, runRowUpdates: updates,
        hotUpdates: hot, nonHotUpdates: updates - hot, hotShare: updates ? hot / updates : null,
        walBytes: Number(wal!.bytes), elapsedMs: Math.round(elapsedMs) })}`);
      // One run-row version a batch: the sequence and the cursor still move with every append.
      expect(updates).toBe(BATCHES);
      expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0])
        .toMatchObject({ nextEventSeq: 2 + BATCHES * BATCH, nativeSourceCursors: { [SOURCE]: 1 + BATCHES * BATCH } });
      // Past the interval, output moves it again.
      const next = 2 + BATCHES * BATCH;
      vi.setSystemTime(start + RUN_ACTIVITY_TOUCH_INTERVAL_MS + 1);
      await appendHeartbeatRunEventBatch(writer, [nativeEvent(next)]);
      expect(await stamp()).toBe(start + RUN_ACTIVITY_TOUCH_INTERVAL_MS + 1);
      // A turn end moves it at once, inside the interval.
      vi.setSystemTime(start + RUN_ACTIVITY_TOUCH_INTERVAL_MS + 2);
      await appendHeartbeatRunEventBatch(writer, [{ ...nativeEvent(next + 1), eventType: "turn.completed" }]);
      expect(await stamp()).toBe(start + RUN_ACTIVITY_TOUCH_INTERVAL_MS + 2);
      expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0])
        .toMatchObject({ nextEventSeq: next + 2, nativeSourceCursors: { [SOURCE]: next + 1 } });
    } finally { vi.useRealTimers(); }
  });

  it("never moves updated_at back when two appends commit out of the order of their stamps", async () => {
    // An append stamps its time before it waits for the run row. A writer that stamped later can commit first.
    const raced = "50000000-0000-4000-8000-000000000004";
    await db.insert(heartbeatRuns).values({ id: raced, companyId, agentId, status: "running", runtimeMode: "native", startedAt: new Date() });
    await appendHeartbeatRunEventBatch(writer, [nativeEvent(1, raced)]);
    const start = Date.now();
    await db.update(heartbeatRuns).set({ updatedAt: new Date(start - 60_000) }).where(eq(heartbeatRuns.id, raced));
    let holderPid = 0;
    /**
     * Waits until `count` backends wait behind the holder: on its row lock, or queued behind an earlier waiter for it.
     * Date is faked below, so the deadline reads performance.now().
     */
    const waiting = async (count: number) => {
      for (const deadline = performance.now() + 15_000; ;) {
        const [row] = await db.execute<{ waiting: number }>(sql`with recursive behind(pid) as (
            select pid from pg_stat_activity where ${holderPid}::int = any(pg_blocking_pids(pid))
            union select activity.pid from pg_stat_activity activity join behind on behind.pid = any(pg_blocking_pids(activity.pid)))
          select count(*)::int as waiting from behind`);
        if (Number(row!.waiting) >= count) return;
        if (performance.now() > deadline) throw new Error(`fewer than ${count} appends waited for the run row`);
        await new Promise(resolve => setTimeout(resolve, 10));
      }
    };
    let release!: () => void, held!: () => void;
    const released = new Promise<void>(resolve => { release = resolve; });
    const holding = new Promise<void>(resolve => { held = resolve; });
    const holder = db.transaction(async tx => {
      const [locked] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid from heartbeat_runs where id = ${raced} for update`);
      holderPid = Number(locked!.pid);
      held();
      await released;
    });
    await holding;
    vi.useFakeTimers({ toFake: ["Date"], now: start + 40_000 });
    let later: Promise<unknown> | undefined, earlier: Promise<unknown> | undefined;
    try {
      later = appendHeartbeatRunEventBatch(writer, [nativeEvent(2, raced)]);
      await waiting(1);
      vi.setSystemTime(start + 20_000);
      earlier = appendHeartbeatRunEventBatch(db, [nativeEvent(3, raced)]);
      await waiting(2);
    } finally {
      release();
      await holder;
      await Promise.allSettled([later, earlier]);
      vi.useRealTimers();
    }
    await later;
    await earlier;
    const [run] = await db.select({ updatedAt: heartbeatRuns.updatedAt, nextEventSeq: heartbeatRuns.nextEventSeq })
      .from(heartbeatRuns).where(eq(heartbeatRuns.id, raced));
    expect(run!.nextEventSeq).toBe(4);
    // The later stamp committed first; the earlier one, committed after it, does not move updated_at back.
    expect(run!.updatedAt.getTime()).toBeGreaterThanOrEqual(start + 40_000 - RUN_ACTIVITY_TOUCH_INTERVAL_MS);
    expect(run!.updatedAt.getTime()).toBeGreaterThanOrEqual(start + 40_000);
  });

  it.each([["legacy", "running"], ["native", "cancelled"]] as const)(
    "moves a %s %s run's updated_at on every append, because a board's owner-gone confirmation of a legacy run is bound to it",
    async (runtimeMode, status) => {
      // recovery/ownership-registry.ts: a legacy controller lease's record version is heartbeat_runs.updated_at, and a
      // confirmation applies only while that version is unchanged. An append inside the touch interval must still change it.
      const other = runtimeMode === "legacy" ? "50000000-0000-4000-8000-000000000005" : "50000000-0000-4000-8000-000000000006";
      await db.insert(heartbeatRuns).values({ id: other, companyId, agentId, status, runtimeMode, startedAt: new Date() });
      const start = Date.now();
      vi.useFakeTimers({ toFake: ["Date"], now: start });
      try {
        const stamps = [start + 1, start + 2, start + RUN_ACTIVITY_TOUCH_INTERVAL_MS / 2];
        const versions: number[] = [];
        for (const [index, at] of stamps.entries()) {
          vi.setSystemTime(at);
          const output = { companyId, agentId, runId: other, eventType: "adapter.invoke", stream: "system" as const, message: `out ${at}` };
          if (index % 2) await appendHeartbeatRunEventBatch(writer, [output, { ...output, eventType: "stdout", stream: "stdout" }]);
          else await appendHeartbeatRunEvent(writer, output);
          const [row] = await db.select({ updatedAt: heartbeatRuns.updatedAt }).from(heartbeatRuns).where(eq(heartbeatRuns.id, other));
          versions.push(row!.updatedAt.getTime());
        }
        expect(versions).toEqual(stamps);
      } finally { vi.useRealTimers(); }
    });

  describe("span ranges", () => {
    const handle = { store: "s3_segments" as const, logRef: "run-row-writes/spans", attemptId: "attempt-1" };
    const spanRun = async (id: string, runtimeMode: "native" | "legacy", updatedAt: Date) => {
      await db.insert(heartbeatRuns).values({ id, companyId, agentId, status: "running", runtimeMode, startedAt: new Date(),
        logStore: "s3_segments", logRef: handle.logRef, logSpanIndex: { attemptId: handle.attemptId, ranges: [] } as never, updatedAt });
      return { id, companyId, agentId };
    };
    const updatedAt = async (id: string) => (await db.select({ at: heartbeatRuns.updatedAt }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, id)))[0]!.at.getTime();
    const batch = (offset: number) => [{ offset, length: 10, count: 2, ts: new Date().toISOString() }];

    it("stamp a legacy run as before: the later of updated_at and the database's now(), and not on a repeated range", async () => {
      const run = await spanRun("50000000-0000-4000-8000-000000000007", "legacy", new Date(Date.now() - 1_000));
      const before = Date.now();
      await publishRunSpanBatches(db, run, handle, batch(0));
      const stamped = await updatedAt(run.id);
      expect(stamped).toBeGreaterThanOrEqual(before - 1_000);
      expect(stamped).toBeLessThanOrEqual(Date.now());
      // The same range again publishes nothing and leaves the run row alone.
      await publishRunSpanBatches(db, run, handle, batch(0));
      expect(await updatedAt(run.id)).toBe(stamped);
      // A later updated_at is never moved back.
      const ahead = Date.now() + 60_000;
      await db.update(heartbeatRuns).set({ updatedAt: new Date(ahead) }).where(eq(heartbeatRuns.id, run.id));
      await publishRunSpanBatches(db, run, handle, batch(10));
      expect(await updatedAt(run.id)).toBe(ahead);
    });

    it("leave a running native run's updated_at inside the interval, and move it with the database's now() past it", async () => {
      const recent = Date.now() - 1_000;
      const run = await spanRun("50000000-0000-4000-8000-000000000008", "native", new Date(recent));
      await publishRunSpanBatches(db, run, handle, batch(0));
      expect(await updatedAt(run.id)).toBe(recent);
      await db.update(heartbeatRuns).set({ updatedAt: new Date(recent - RUN_ACTIVITY_TOUCH_INTERVAL_MS) }).where(eq(heartbeatRuns.id, run.id));
      const before = Date.now();
      await publishRunSpanBatches(db, run, handle, batch(10));
      const stamped = await updatedAt(run.id);
      expect(stamped).toBeGreaterThanOrEqual(before - 1_000);
      expect(stamped).toBeLessThanOrEqual(Date.now());
    });
  });
});
