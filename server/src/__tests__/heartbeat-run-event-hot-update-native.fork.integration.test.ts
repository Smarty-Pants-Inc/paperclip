import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { sql } from "drizzle-orm";
import { agents, companies, createDb, heartbeatRuns, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { appendHeartbeatRunEvent, appendHeartbeatRunEventBatch } from "../services/heartbeat-run-events.js";
import { getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport({ localOnly: true });
const describeEmbeddedPostgres = support.supported ? describe : describe.skip;

const EVENTS = 1_000;
const BATCH_SIZE = 20;

type TableDelta = {
  inserts: number;
  updates: number;
  hotUpdates: number;
  hotShare: number | null;
};

type TableSnapshot = Map<string, { inserts: number; updates: number; hotUpdates: number }>;

type Measurement = {
  path: "single" | "batched" | "single-locked";
  events: number;
  batches: number;
  walBytes: number;
  walBytesPerEvent: number;
  indexEntriesWritten: number;
  indexEntriesWrittenPerEvent: number;
  tables: Record<string, TableDelta>;
  heartbeatRunsHotShare: number | null;
  heartbeatRunsIndexes: number;
  nextEventSeq: number;
  eventRows: number;
};

describeEmbeddedPostgres("native run event append HOT update cost", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb>;
  let writer: ReturnType<typeof createDb>;
  const companyId = randomUUID();
  const agentId = randomUUID();

  const snapshot = async (): Promise<TableSnapshot> => {
    await writer.execute(sql`select pg_stat_force_next_flush()`);
    await writer.execute(sql`select pg_stat_clear_snapshot()`);
    const rows = await writer.execute<{ relname: string; ins: string; upd: string; hot: string }>(sql`
      select relname, n_tup_ins::text as ins, n_tup_upd::text as upd, n_tup_hot_upd::text as hot
      from pg_stat_user_tables`);
    return new Map(rows.map(row => [row.relname, {
      inserts: Number(row.ins),
      updates: Number(row.upd),
      hotUpdates: Number(row.hot),
    }]));
  };

  const currentLsn = async () => (await writer.execute<{ lsn: string }>(sql`
    select pg_current_wal_lsn()::text as lsn`))[0]!.lsn;

  const btreeInsertLeafEntries = async (startLsn: string, endLsn: string) => {
    const rows = await writer.execute<Record<string, unknown>>(sql`
      select * from pg_get_wal_stats(${startLsn}::pg_lsn, ${endLsn}::pg_lsn, true)`);
    return rows.reduce((total, row) => (
      row["resource_manager/record_type"] === "Btree/INSERT_LEAF" ? total + Number(row.count) : total
    ), 0);
  };

  const measure = async (
    path: Measurement["path"],
    append: (runId: string) => Promise<void>,
  ): Promise<Measurement> => {
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId,
      status: "running",
      runtimeMode: "native",
      // Older than the append clock, so every append writes a fresh updated_at.
      updatedAt: new Date(Date.now() - 60_000),
    });
    const before = await snapshot();
    const startLsn = await currentLsn();
    await append(runId);
    const endLsn = await currentLsn();
    const after = await snapshot();

    const [wal] = await writer.execute<{ bytes: string }>(sql`
      select pg_wal_lsn_diff(${endLsn}::pg_lsn, ${startLsn}::pg_lsn)::text as bytes`);
    const indexEntriesWritten = await btreeInsertLeafEntries(startLsn, endLsn);
    const [indexCount] = await writer.execute<{ indexes: number }>(sql`
      select count(*)::int as indexes from pg_index where indrelid = 'heartbeat_runs'::regclass`);
    const [run] = await writer.execute<{ next_event_seq: string }>(sql`
      select next_event_seq::text as next_event_seq from heartbeat_runs where id = ${runId}`);
    const [events] = await writer.execute<{ count: string }>(sql`
      select count(*)::text as count from heartbeat_run_events where run_id = ${runId}`);

    const tables: Record<string, TableDelta> = {};
    for (const [name, post] of after) {
      const pre = before.get(name) ?? { inserts: 0, updates: 0, hotUpdates: 0 };
      const inserts = post.inserts - pre.inserts;
      const updates = post.updates - pre.updates;
      const hotUpdates = post.hotUpdates - pre.hotUpdates;
      if (inserts === 0 && updates === 0) continue;
      tables[name] = {
        inserts,
        updates,
        hotUpdates,
        hotShare: updates > 0 ? hotUpdates / updates : null,
      };
    }

    const walBytes = Number(wal!.bytes);
    return {
      path,
      events: EVENTS,
      batches: path === "batched" ? EVENTS / BATCH_SIZE : EVENTS,
      walBytes,
      walBytesPerEvent: walBytes / EVENTS,
      indexEntriesWritten,
      indexEntriesWrittenPerEvent: indexEntriesWritten / EVENTS,
      tables,
      heartbeatRunsHotShare: tables.heartbeat_runs?.hotShare ?? null,
      heartbeatRunsIndexes: Number(indexCount!.indexes),
      nextEventSeq: Number(run!.next_event_seq),
      eventRows: Number(events!.count),
    };
  };

  const singleAppend = async (runId: string, locked = false) => {
    for (let ordinal = 0; ordinal < EVENTS; ordinal += 1) {
      const receipt = await appendHeartbeatRunEvent(writer, {
        companyId,
        agentId,
        runId,
        eventType: "run.performance.span",
        stream: "system",
        level: "info",
        message: `single-${ordinal}`,
        payload: { ordinal },
        ...(locked ? { assertWritable: () => {} } : {}),
      });
      if (receipt.disposition !== "committed") throw new Error("single append did not commit");
    }
  };

  const batchedAppend = async (runId: string) => {
    for (let batch = 0; batch < EVENTS / BATCH_SIZE; batch += 1) {
      const receipts = await appendHeartbeatRunEventBatch(writer, Array.from({ length: BATCH_SIZE }, (_, index) => ({
        companyId,
        agentId,
        runId,
        eventType: "run.performance.span",
        stream: "system",
        level: "info",
        message: `batched-${batch * BATCH_SIZE + index}`,
        payload: { ordinal: batch * BATCH_SIZE + index },
      })));
      if (receipts.length !== BATCH_SIZE || receipts.some(receipt => receipt.disposition !== "committed")) {
        throw new Error("batched append did not commit every event");
      }
    }
  };

  const expectHotAppend = (result: Measurement) => {
    const runs = result.tables.heartbeat_runs;
    const hot = runs?.hotUpdates ?? 0;
    const updates = runs?.updates ?? 0;
    const hotShare = updates > 0 ? hot / updates : 0;
    const summary = `heartbeat_runs HOT updates: ${hot}/${updates} (${(hotShare * 100).toFixed(1)}%), `
      + `${result.walBytesPerEvent.toFixed(1)} WAL bytes/event, `
      + `${result.indexEntriesWrittenPerEvent.toFixed(1)} index entries/event, `
      + `${result.heartbeatRunsIndexes} indexes on heartbeat_runs`;
    console.log(`[native-run-event-hot-update] ${result.path} ${summary}`);
    expect(result.eventRows, `${result.path} must append all 1,000 events`).toBe(EVENTS);
    expect(result.nextEventSeq, `${result.path} must reserve 1,000 sequence numbers`).toBe(EVENTS + 1);
    expect(result.tables.heartbeat_runs).toMatchObject({ inserts: 0, updates: result.batches });
    expect(hotShare, `a running native run's event append must be HOT: ${summary}`).toBeGreaterThanOrEqual(0.95);
    expect(result.indexEntriesWrittenPerEvent, `a running native run's event append must write at most 5 index entries: ${summary}`).toBeLessThanOrEqual(5);
  };

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-native-run-event-hot-update-", { localOnly: true });
    db = createDb(temporary.connectionString);
    writer = createDb(temporary.connectionString, { maxConnections: 1, prepare: true });
    await db.execute(sql`create extension if not exists pg_walinspect`);
    await db.insert(companies).values({ id: companyId, name: "Native hot update measurement", issuePrefix: "NHT" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Native event writer" });
  }, 60_000);

  afterAll(async () => {
    await writer?.$client.end({ timeout: 1 });
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  it("keeps a running native run's ordinary event appends HOT", async () => {
    expectHotAppend(await measure("single", runId => singleAppend(runId)));
    expectHotAppend(await measure("batched", batchedAppend));
  }, 120_000);

  it("keeps a running native run's locked event appends through reserveRunEventSeq HOT", async () => {
    expectHotAppend(await measure("single-locked", runId => singleAppend(runId, true)));
  }, 120_000);
});
