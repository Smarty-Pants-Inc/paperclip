import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { and, eq } from "drizzle-orm";
import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, issues, runEventsDb } from "@paperclipai/db";
import { appendHeartbeatRunEvent, appendHeartbeatRunEventBatch } from "../services/heartbeat-run-events.js";
import { nativeSha256 } from "../services/native-runtime/canonical.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createFullDatabaseResponseCapture, installDatabaseResponseCapture } from "./helpers/full-database-response-capture.js";

// The source cursor of a native event stream with holes: the acknowledgement of each append is exactly what is
// stored from source sequence 1, whatever order the holes fill in, whoever wrote the events below the cursor.
// Each invocation runs on its own new embedded database with its own ids, and drops the whole database at the end: it
// never deletes stored events, and never touches rows it did not create.
const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

describeEmbeddedPostgres("native source cursors through holes", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb>;
  let otherDb: ReturnType<typeof createDb>;
  const companyId = randomUUID();
  const agentId = randomUUID();

  const makeRun = async () => {
    const id = randomUUID();
    await db.insert(heartbeatRuns).values({ id, companyId, agentId, status: "running" });
    return id;
  };
  const ownRun = (id: string) => and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, id));
  const readRun = async (id: string) => (await db.select().from(heartbeatRuns).where(ownRun(id)))[0]!;
  const readEvents = (id: string) => db.select().from(heartbeatRunEvents)
    .where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, id))).orderBy(heartbeatRunEvents.seq);
  const nativeEvent = (runId: string, sourceSeq: number, eventType = "item.delta") => ({
    companyId, agentId, runId, eventType, stream: "system", level: "info", payload: { prpEvent: { sourceSeq } },
    nativeSource: { sourceInstanceId: "native-writer", sourceEventId: `native-writer:${sourceSeq}`, sourceSeq,
      protocolSchemaVersion: 1, canonicalPayload: { sourceSeq } },
  });
  const nativeTaskRun = async (title: string) => {
    const runId = await makeRun();
    const [issue] = await db.insert(issues).values({ companyId, title }).returning();
    await db.update(heartbeatRuns).set({ nativeIssueId: issue!.id, runtimeMode: "native" }).where(ownRun(runId));
    return runId;
  };

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-source-cursor-holes-", { localOnly: true });
    db = createDb(temporary.connectionString);
    otherDb = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Source cursor holes", issuePrefix: "SCH" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Event agent" });
  }, 60_000);
  afterAll(async () => {
    // Nothing to delete: the database is this invocation's own, and cleanup drops it.
    await otherDb?.$client.end({ timeout: 1 });
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  it.each(["default", "prepared"] as const)("acknowledges exactly the stored run from 1 through holes, fills in any order, replays and wakes (%s statements)", async (mode) => {
    const connection = mode === "default" ? db : createDb(temporary!.connectionString, { prepare: true });
    let state = mode === "default" ? 0x51c0_7e11 : 0x0dd5_eed5;
    const random = (limit: number) => {
      state = (Math.imul(state ^ (state >>> 15), 0x2c1b3c6d) + 0x6d2b79f5) >>> 0;
      return state % limit;
    };
    const contiguous = (stored: Set<number>) => { let end = 0; while (stored.has(end + 1)) end += 1; return end; };
    try {
      for (let stream = 0; stream < 8; stream += 1) {
        // Half the streams start without their first event (1, or 2 and up, missing), as an attached run does.
        const runId = stream % 2 ? await nativeTaskRun(`Holes ${mode} ${stream}`) : await makeRun();
        const stored = new Set<number>();
        let next = 1 + random(3);
        for (let step = 0; step < 40; step += 1) {
          const choice = random(12);
          const missing = Array.from({ length: next - 1 }, (_, index) => index + 1).filter(sourceSeq => !stored.has(sourceSeq));
          let sourceSeqs: number[];
          if (choice < 4) sourceSeqs = Array.from({ length: 1 + random(6) }, (_, index) => next + index);
          else if (choice < 6) sourceSeqs = Array.from({ length: 1 + random(4) }, (_, index) => next + 1 + random(4) + index);
          else if (choice < 9 && missing.length > 0) {
            // Fill some holes, later ones first as often as earlier ones.
            sourceSeqs = missing.filter(() => random(2) === 0).slice(0, 4);
            if (random(2)) sourceSeqs.reverse();
            if (sourceSeqs.length === 0) sourceSeqs = [missing[random(missing.length)]!];
          } else if (stored.size > 0) {
            const replayed = [...stored];
            sourceSeqs = Array.from({ length: 1 + random(3) }, () => replayed[random(replayed.length)]!);
            sourceSeqs = [...new Set(sourceSeqs)];
          } else sourceSeqs = [next];
          // Deltas take the one-statement path when they can; turn ends and, on the task runs, progress take the
          // locked path with their wakes, replays included.
          const eventType = ["item.delta", "turn.completed", stream % 2 ? "tool.execution.progressed" : "item.delta"][random(3)]!;
          const inputs = sourceSeqs.map(sourceSeq => ({ ...nativeEvent(runId, sourceSeq, eventType), runId }));
          const result = random(4) === 0 && inputs.length === 1
            ? [await appendHeartbeatRunEvent(connection, inputs[0]!)]
            : await appendHeartbeatRunEventBatch(connection, inputs);
          const expected = sourceSeqs.map(sourceSeq => {
            const disposition = stored.has(sourceSeq) ? "duplicate" : "committed";
            stored.add(sourceSeq);
            return [sourceSeq, disposition, contiguous(stored)];
          });
          expect(result.map(receipt => [receipt.row.sourceSeq, receipt.disposition, receipt.highestContiguousSourceSeq])).toEqual(expected);
          next = Math.max(next, ...sourceSeqs.map(sourceSeq => sourceSeq + 1));
        }
        // The cursor never claims an event that is not stored.
        const cursor = (await readRun(runId)).nativeSourceCursors?.["native-writer"];
        if (cursor !== undefined) expect(cursor).toBeLessThanOrEqual(contiguous(stored));
        expect((await readEvents(runId)).map(row => row.sourceSeq).sort((a, b) => a! - b!)).toEqual([...stored].sort((a, b) => a - b));
      }
    } finally {
      if (connection !== db) await connection.$client.end({ timeout: 1 });
    }
  }, 120_000);

  it("acknowledges exactly the stored run from 1 when one writer fills holes while another appends past them", async () => {
    const runId = await makeRun();
    // 1..40 without 5, 12, 13 and 30.
    const holes = [5, 12, 13, 30];
    await appendHeartbeatRunEventBatch(db, Array.from({ length: 40 }, (_, index) => index + 1)
      .filter(sourceSeq => !holes.includes(sourceSeq)).map(sourceSeq => nativeEvent(runId, sourceSeq)));
    const [filler, appender] = await Promise.all([
      (async () => { const out = []; for (const sourceSeq of [30, 13, 5, 12]) out.push(await appendHeartbeatRunEvent(otherDb, nativeEvent(runId, sourceSeq))); return out; })(),
      (async () => { const out = []; for (let start = 41; start <= 100; start += 6) {
        out.push(...await appendHeartbeatRunEventBatch(db, Array.from({ length: 6 }, (_, index) => nativeEvent(runId, start + index))));
      } return out; })(),
    ]);
    // The run lock orders the commits as their event sequences do. Replayed in that order, each
    // acknowledgement is exactly what was stored from 1 when it was given.
    const stored = new Set(Array.from({ length: 40 }, (_, index) => index + 1).filter(sourceSeq => !holes.includes(sourceSeq)));
    const contiguous = () => { let end = 0; while (stored.has(end + 1)) end += 1; return end; };
    for (const receipt of [...filler, ...appender].sort((a, b) => a.row.seq - b.row.seq)) {
      expect(receipt.disposition).toBe("committed");
      stored.add(receipt.row.sourceSeq!);
      expect([receipt.row.sourceSeq, receipt.highestContiguousSourceSeq]).toEqual([receipt.row.sourceSeq, contiguous()]);
    }
    expect((await appendHeartbeatRunEvent(db, nativeEvent(runId, 101))).highestContiguousSourceSeq).toBe(101);
    expect((await readRun(runId)).nativeSourceCursors).toEqual({ "native-writer": 101 });
  });

  /** Stores source events the way a writer that keeps no cursor does (the run coordinator store, an older server). */
  const storeWithoutCursor = async (runId: string, sourceSeqs: number[], cursor?: number) => db.transaction(async tx => {
    const [run] = await tx.select({ nextEventSeq: heartbeatRuns.nextEventSeq }).from(heartbeatRuns)
      .where(ownRun(runId)).for("update");
    await tx.insert(heartbeatRunEvents).values(sourceSeqs.map((sourceSeq, index) => ({
      companyId, agentId, runId, seq: run!.nextEventSeq + index, eventType: "item.delta", stream: "system", level: "info",
      payload: { prpEvent: { sourceSeq } }, sourceInstanceId: "native-writer", sourceEventId: `native-writer:${sourceSeq}`,
      sourceSeq, sourcePayloadSha256: nativeSha256({ sourceSeq }), protocolSchemaVersion: 1,
    })));
    await tx.update(heartbeatRuns).set({ nextEventSeq: run!.nextEventSeq + sourceSeqs.length,
      ...(cursor === undefined ? {} : { nativeSourceCursors: { "native-writer": cursor } }) }).where(ownRun(runId));
  });

  it("acknowledges everything stored from 1 when a replay falls at or below a cursor that another writer left behind", async () => {
    const runId = await makeRun();
    await appendHeartbeatRunEvent(db, nativeEvent(runId, 1));
    await storeWithoutCursor(runId, [2, 3]);
    expect((await readRun(runId)).nativeSourceCursors).toEqual({ "native-writer": 1 });
    const replayed = await appendHeartbeatRunEventBatch(db, [2, 1].map(sourceSeq => nativeEvent(runId, sourceSeq)));
    expect(replayed.map(receipt => [receipt.disposition, receipt.row.sourceSeq, receipt.highestContiguousSourceSeq]))
      .toEqual([["duplicate", 2, 3], ["duplicate", 1, 3]]);
    // The same replay through the locked path of a waking event.
    const task = await nativeTaskRun("Stale cursor replay");
    await appendHeartbeatRunEvent(db, nativeEvent(task, 1));
    await storeWithoutCursor(task, [2, 3]);
    expect((await appendHeartbeatRunEvent(db, nativeEvent(task, 1, "tool.execution.progressed")))
      .highestContiguousSourceSeq).toBe(3);
  });

  it("acknowledges everything stored from 1 after an older server fills a hole below the cursor and moves it", async () => {
    const runId = await makeRun();
    await appendHeartbeatRunEventBatch(db, [1, 3].map(sourceSeq => nativeEvent(runId, sourceSeq)));
    expect((await readRun(runId)).nativeSourceCursors).toEqual({ "native-writer": 1 });
    // A server from before this change fills 2 as an in-order event: it moves the cursor to 2 without looking past it.
    await storeWithoutCursor(runId, [2], 2);
    const replayed = await appendHeartbeatRunEventBatch(db, [3, 2].map(sourceSeq => nativeEvent(runId, sourceSeq)));
    expect(replayed.map(receipt => [receipt.disposition, receipt.row.sourceSeq, receipt.highestContiguousSourceSeq]))
      .toEqual([["duplicate", 3, 3], ["duplicate", 2, 3]]);
    expect((await appendHeartbeatRunEvent(db, nativeEvent(runId, 4))).highestContiguousSourceSeq).toBe(4);
  });

  it("reads the run's events once, in the append's own statement, for a new event after a gap on a long run", async () => {
    // Beside the canonical allocator's response budget: the same long history with a hole, measured per statement.
    const runId = await makeRun();
    for (let batch = 0; batch < 10; batch += 1) {
      await db.insert(heartbeatRunEvents).values(Array.from({ length: 500 }, (_, index) => {
        const seq = batch * 500 + index + 1;
        return { companyId, agentId, runId, seq, eventType: "item.delta", sourceInstanceId: "native-writer",
          sourceSeq: seq, sourceEventId: `seed:${seq}` };
      }));
    }
    await db.update(heartbeatRuns).set({ nextEventSeq: 5001, nativeSourceCursors: { "native-writer": 5000 } }).where(ownRun(runId));
    const measured = createDb(temporary!.connectionString, { maxConnections: 1 });
    const entries: Array<Record<string, unknown>> = [], now = Date.now();
    const capture = createFullDatabaseResponseCapture({ start: now - 100, end: now + 59_000 }, entry => entries.push(entry));
    installDatabaseResponseCapture(runEventsDb(measured), { heartbeatRunEvents, heartbeatRuns }, capture);
    try {
      expect((await appendHeartbeatRunEvent(measured, nativeEvent(runId, 5002))).highestContiguousSourceSeq).toBe(5000);
    } finally {
      capture.flush();
      await measured.$client.end({ timeout: 1 });
    }
    const responses = entries.filter(entry => entry.event === "paperclip.test_db_response_capture.entry.v1");
    const total = (table: string, field: string) => responses.filter(entry => entry.table === table)
      .reduce((sum, entry) => sum + Number(entry[field]), 0);
    // Three statements, each once: the in-order statement, which finds the gap and writes nothing; the lock read of the
    // run row; then the append, the one statement that reads the run's events, which returns the one event it wrote.
    expect(responses.map(entry => [entry.table, entry.operation, Number(entry.calls), Number(entry.rows)]).sort())
      .toEqual([["heartbeat_run_events", "execute", 1, 1], ["heartbeat_runs", "execute", 1, 1], ["other", "execute", 1, 0]]);
    expect(total("heartbeat_run_events", "responseValueBytes")).toBeLessThan(2048);
  });
});
