import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { eq, sql } from "drizzle-orm";
import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns } from "@paperclipai/db";
import { appendHeartbeatRunEventBatch } from "../services/heartbeat-run-events.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// A streamed answer reaches the server as batches of output events (the control plane flushes every
// 250 ms or 100 events). Each batch's append also rewrites the wide, indexed heartbeat_runs row. Ten
// batches of 20 deltas, with no turn boundary, are appended through the product's batch append on one
// prepared connection, and the run row versions they wrote are read from pg_stat_user_tables
// (n_tup_upd counts HOT updates too).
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

  const nativeEvent = (sourceSeq: number) => ({
    companyId, agentId, runId, eventType: "item.delta", stream: "assistant", level: "info",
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
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", startedAt: new Date(),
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

  it("ten non-boundary output batches update the run row at most once", async () => {
    const before = await counters();
    const started = process.hrtime.bigint();
    for (let batch = 0; batch < BATCHES; batch += 1) {
      const first = 2 + batch * BATCH;
      const receipts = await appendHeartbeatRunEventBatch(writer,
        Array.from({ length: BATCH }, (_, index) => nativeEvent(first + index)));
      expect(receipts.map(receipt => receipt.highestContiguousSourceSeq)).toEqual(Array.from({ length: BATCH }, (_, index) => first + index));
    }
    const elapsedMs = Number(process.hrtime.bigint() - started) / 1e6;
    const after = await counters();
    const [wal] = await writer.execute<{ bytes: string }>(sql`select pg_wal_lsn_diff(${after.lsn}::pg_lsn, ${before.lsn}::pg_lsn)::text as bytes`);
    const updates = after.upd - before.upd, hot = after.hot - before.hot;
    const run = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!;
    console.log(`[run-row-writes] ${JSON.stringify({ batches: BATCHES, eventsPerBatch: BATCH, runRowUpdates: updates,
      hotUpdates: hot, nonHotUpdates: updates - hot, hotShare: updates ? hot / updates : null,
      walBytes: Number(wal!.bytes), elapsedMs: Math.round(elapsedMs) })}`);
    expect(run).toMatchObject({ nextEventSeq: 2 + BATCHES * BATCH, nativeSourceCursors: { [SOURCE]: 1 + BATCHES * BATCH } });
    expect(updates).toBeLessThanOrEqual(1);
  });
});
