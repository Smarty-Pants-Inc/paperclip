import { mkdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { eq, inArray, sql } from "drizzle-orm";
import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { appendHeartbeatRunEventBatch } from "../services/heartbeat-run-events.js";
import { nativeSha256 } from "../services/native-runtime/canonical.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// What one batch append of a long run reads from heartbeat_run_events, statement by statement. Every
// statement the append sends runs under auto_explain (ANALYZE, BUFFERS), on one connection, with
// prepared statements on as in production. A lookup that reads 50 or more buffers of the run's events
// grows with the run: an index probe of one source sequence reads a few. The cases plan each statement
// for its own values. Which plan a reused generic plan picks depends on the database's statistics; the
// last case records it without a bound.
const support = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = support.supported ? describe : describe.skip;

const RUN_EVENTS = 50_000;
const BATCH = 20;
const EVENT_READ_BUDGET = 50;
const SOURCE = "native-writer";
const SHORT_RUNS = 2_000;
const SHORT_RUN_EVENTS = 10;

type PlanNode = Record<string, unknown> & { Plans?: PlanNode[] };
type Explained = { text: string; plan: PlanNode; buffers: number; eventReads: number; recount: boolean; runRowUpdates: number };

const scans = new Set(["Seq Scan", "Index Scan", "Index Only Scan", "Bitmap Index Scan", "Bitmap Heap Scan", "Tid Scan"]);
const blocks = (node: PlanNode) => Number(node["Shared Hit Blocks"] ?? 0) + Number(node["Shared Read Blocks"] ?? 0);

describeEmbeddedPostgres("the event dedupe lookups of a batch append on a run with 50,000 events", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb>;
  let measured: ReturnType<typeof createDb>;
  let otherWriter: ReturnType<typeof createDb>;
  let eventIndexes = new Set<string>();
  const companyId = "40000000-0000-4000-8000-000000000001";
  const agentId = "40000000-0000-4000-8000-000000000002";
  const run = (ordinal: number) => `40000000-0000-4000-8000-${String(ordinal).padStart(12, "0")}`;
  const runs = {
    control: run(10), gap: run(11), interior: run(12), concurrentFirst: run(13), ownerLost: run(14), twoWriters: run(15),
    genericControl: run(16), genericGap: run(17),
  };
  const report: Record<string, unknown> = {};

  const nativeEvent = (runId: string, sourceSeq: number, payloadSeq = sourceSeq) => ({
    companyId, agentId, runId, eventType: "item.delta", stream: "system", level: "info", payload: { prpEvent: { sourceSeq: payloadSeq } },
    nativeSource: { sourceInstanceId: SOURCE, sourceEventId: `${SOURCE}:${sourceSeq}`, sourceSeq, protocolSchemaVersion: 1,
      canonicalPayload: { sourceSeq: payloadSeq } },
  });
  const range = (first: number, count: number) => Array.from({ length: count }, (_, index) => first + index);
  const batchOf = (runId: string, sourceSeqs: number[]) => sourceSeqs.map(sourceSeq => nativeEvent(runId, sourceSeq));
  const readRun = async (id: string) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id)))[0]!;
  const readTail = async (id: string, fromSeq: number) => (await db.execute<{ seq: number; source_seq: number | null }>(sql`
    select seq, source_seq from heartbeat_run_events where run_id = ${id} and seq >= ${fromSeq} order by seq`))
    .map(row => [Number(row.seq), row.source_seq === null ? null : Number(row.source_seq)]);
  const receipts = (result: Awaited<ReturnType<typeof appendHeartbeatRunEventBatch>>) =>
    result.map(receipt => [receipt.disposition, receipt.row.seq, receipt.row.sourceSeq, receipt.highestContiguousSourceSeq]);

  /** Seeds one run's source events, sequence 1 upwards, as an older stream left them. */
  const seed = async (runId: string, sourceSeqs: string, cursor: number | null) => {
    await db.execute(sql`
      insert into heartbeat_run_events (company_id, run_id, agent_id, seq, event_type, stream, level, payload,
        source_instance_id, source_event_id, source_seq, source_payload_sha256, protocol_schema_version)
      select ${companyId}::uuid, ${runId}::uuid, ${agentId}::uuid, row_number() over (order by s), 'item.delta', 'system', 'info',
        jsonb_build_object('prpEvent', jsonb_build_object('sourceSeq', s)), ${SOURCE}, ${SOURCE} || ':' || s, s,
        encode(sha256(convert_to('{"sourceSeq":' || s || '}', 'UTF8')), 'hex'), 1
      from (${sql.raw(sourceSeqs)}) as stored(s)`);
    const [{ count }] = await db.execute<{ count: number }>(sql`select count(*)::int as count from heartbeat_run_events where run_id = ${runId}`);
    await db.update(heartbeatRuns).set({ nextEventSeq: Number(count) + 1,
      nativeSourceCursors: cursor === null ? null : { [SOURCE]: cursor } }).where(eq(heartbeatRuns.id, runId));
  };

  const explain = (message: string): Explained => {
    const parsed = JSON.parse(message.slice(message.indexOf("{"))) as { "Query Text": string; Plan: PlanNode };
    let eventReads = 0, runRowUpdates = 0, recount = false;
    // A recount is the retained count's scan of the source's events, run at least once.
    const walk = (node: PlanNode, inRetained: boolean) => {
      const children = node.Plans ?? [];
      const own = blocks(node) - children.reduce((sum, child) => sum + blocks(child), 0);
      const relation = node["Relation Name"] as string | undefined, index = node["Index Name"] as string | undefined;
      const retained = inRetained || node["Subplan Name"] === "CTE retained";
      if (scans.has(String(node["Node Type"])) && (relation === "heartbeat_run_events" || (index && eventIndexes.has(index)))) {
        eventReads += own;
        if (retained && Number(node["Actual Loops"] ?? 0) > 0) recount = true;
      }
      if (node["Node Type"] === "ModifyTable" && node.Operation === "Update" && relation === "heartbeat_runs") {
        runRowUpdates += Number(node["Actual Rows"] ?? 0);
      }
      for (const child of children) walk(child, retained);
    };
    walk(parsed.Plan, false);
    const text = parsed["Query Text"].trim().replace(/\s+/g, " ");
    return { text, plan: parsed.Plan, buffers: blocks(parsed.Plan), eventReads, recount, runRowUpdates };
  };

  /** Runs one append on the measured connection and returns every statement it sent and the plan of each. */
  const measure = async <T>(name: string, action: (connection: typeof db) => Promise<T>) => {
    const notices: string[] = [], sent: string[] = [];
    const log = console.log;
    console.log = (...values: unknown[]) => {
      const message = (values[0] as { message?: unknown } | undefined)?.message;
      if (typeof message === "string" && message.startsWith("duration:")) notices.push(message);
      else log(...values);
    };
    const options = measured.$client.options as { debug?: unknown };
    options.debug = (_connection: number, text: string) => { sent.push(text.trim().replace(/\s+/g, " ")); };
    let outcome: { result?: T; error?: unknown };
    try { outcome = { result: await action(measured) }; }
    catch (error) { outcome = { error }; }
    finally { console.log = log; options.debug = undefined; }
    const plans = notices.map(explain);
    const summary = {
      statements: sent.length,
      explained: plans.length,
      recounts: plans.filter(plan => plan.recount).length,
      runRowUpdates: plans.reduce((sum, plan) => sum + plan.runRowUpdates, 0),
      buffers: plans.reduce((sum, plan) => sum + plan.buffers, 0),
      eventReads: plans.reduce((sum, plan) => sum + plan.eventReads, 0),
      maxEventReads: Math.max(0, ...plans.map(plan => plan.eventReads)),
    };
    report[name] = { ...summary, sent, plans: plans.map(({ text, plan, buffers, eventReads }) => ({ text, buffers, eventReads, plan })) };
    log(`[dedupe-plan] ${name}: ${JSON.stringify(summary)}`);
    return { ...outcome, plans, sent, summary };
  };
  /** Every statement the append ran read fewer than 50 buffers of the run's events. */
  const expectBoundedReads = (plans: Explained[]) => {
    expect(plans.length).toBeGreaterThan(0);
    expect(plans.map(plan => [plan.text.slice(0, 80), plan.eventReads])
      .filter(([, eventReads]) => Number(eventReads) >= EVENT_READ_BUDGET)).toEqual([]);
  };

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-dedupe-plan-", { localOnly: true });
    db = createDb(temporary.connectionString);
    otherWriter = createDb(temporary.connectionString, { prepare: true });
    measured = createDb(temporary.connectionString, { maxConnections: 1, prepare: true });
    await measured.execute(sql`load 'auto_explain'`);
    for (const setting of ["auto_explain.log_min_duration = 0", "auto_explain.log_analyze = on", "auto_explain.log_buffers = on",
      "auto_explain.log_timing = off", "auto_explain.log_format = 'json'", "auto_explain.log_level = 'notice'",
      // The test database sends the client warnings only.
      "client_min_messages = notice", "plan_cache_mode = force_custom_plan"]) {
      await measured.execute(sql.raw(`set ${setting}`));
    }
    await db.insert(companies).values({ id: companyId, name: "Dedupe plan", issuePrefix: "DDP" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Dedupe agent" });
    await db.insert(heartbeatRuns).values(Object.values(runs).map(id => ({ id, companyId, agentId, status: "running" })));
    // Seeded rows carry the hash the product stores for the same payload.
    expect(nativeSha256({ sourceSeq: 12_345 })).toBe((await db.execute<{ hash: string }>(sql`
      select encode(sha256(convert_to('{"sourceSeq":12345}', 'UTF8')), 'hex') as hash`))[0]!.hash);
    // The control streamed 1..50000 in order and keeps its cursor. Every other run misses source
    // sequence 1 (an attached successor starts above it) or one interior sequence, so it has none.
    await seed(runs.control, `select generate_series(1, ${RUN_EVENTS})`, RUN_EVENTS);
    await seed(runs.genericControl, `select generate_series(1, ${RUN_EVENTS})`, RUN_EVENTS);
    for (const id of [runs.gap, runs.concurrentFirst, runs.ownerLost, runs.twoWriters, runs.genericGap]) {
      await seed(id, `select generate_series(2, ${RUN_EVENTS + 1})`, null);
    }
    await seed(runs.interior, `select s from generate_series(1, ${RUN_EVENTS}) s where s <> ${RUN_EVENTS / 2}`, null);
    // Production holds many short runs beside the long ones, and plans a prepared statement for any
    // run once it reuses a generic plan. With seven runs alone, every run_id would look like a seventh of
    // the table and a generic plan would scan it. Short runs of the same source name give run_id the
    // spread it has in production.
    await db.execute(sql`
      insert into heartbeat_runs (id, company_id, agent_id, status)
      select gen_random_uuid(), ${companyId}::uuid, ${agentId}::uuid, 'succeeded' from generate_series(1, ${SHORT_RUNS})`);
    await db.execute(sql`
      insert into heartbeat_run_events (company_id, run_id, agent_id, seq, event_type, stream, level, payload,
        source_instance_id, source_event_id, source_seq, source_payload_sha256, protocol_schema_version)
      select r.company_id, r.id, r.agent_id, s, 'item.delta', 'system', 'info', jsonb_build_object('prpEvent', jsonb_build_object('sourceSeq', s)),
        ${SOURCE}, ${SOURCE} || ':' || s, s, encode(sha256(convert_to('{"sourceSeq":' || s || '}', 'UTF8')), 'hex'), 1
      from heartbeat_runs r cross join generate_series(1, ${SHORT_RUN_EVENTS}) s
      where r.company_id = ${companyId}::uuid and r.status = 'succeeded'`);
    await db.execute(sql`vacuum (analyze) heartbeat_run_events`);
    await db.execute(sql`vacuum (analyze) heartbeat_runs`);
    eventIndexes = new Set((await db.execute<{ indexname: string }>(sql`
      select indexname from pg_indexes where tablename = 'heartbeat_run_events'`)).map(row => row.indexname));
  }, 180_000);

  afterAll(async () => {
    const out = process.env.PAPERCLIP_EVENT_DEDUPE_PLAN_OUT;
    if (out) {
      mkdirSync(out, { recursive: true });
      writeFileSync(join(out, "dedupe-plan.json"), `${JSON.stringify(report, null, 2)}\n`);
    }
    try {
      await db?.delete(nativeRunFinalizations).where(eq(nativeRunFinalizations.companyId, companyId));
      await db?.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.companyId, companyId));
      await db?.delete(heartbeatRuns).where(inArray(heartbeatRuns.companyId, [companyId]));
      await db?.delete(issues).where(eq(issues.companyId, companyId));
    } finally {
      await measured?.$client.end({ timeout: 1 });
      await otherWriter?.$client.end({ timeout: 1 });
      await db?.$client.end({ timeout: 1 });
      await temporary?.cleanup();
    }
  });

  it("control: a run that streamed 1..50000 in order appends the next 20 in one statement", async () => {
    const appended = await measure("control", connection =>
      appendHeartbeatRunEventBatch(connection, batchOf(runs.control, range(RUN_EVENTS + 1, BATCH))));
    expect(appended.error).toBeUndefined();
    expect(receipts(appended.result!)).toEqual(range(RUN_EVENTS + 1, BATCH)
      .map((sourceSeq, index) => ["committed", RUN_EVENTS + 1 + index, sourceSeq, sourceSeq]));
    expect(appended.sent).toHaveLength(1);
    expect(appended.summary.recounts).toBe(0);
    expectBoundedReads(appended.plans);
  });

  it("gap: a run without source sequence 1 appends 20 events without reading the run's other events", async () => {
    const appended = await measure("gap", connection =>
      appendHeartbeatRunEventBatch(connection, batchOf(runs.gap, range(RUN_EVENTS + 2, BATCH))));
    expect(appended.error).toBeUndefined();
    // Nothing is contiguous from 1 until 1 arrives: every receipt acknowledges 0.
    expect(receipts(appended.result!)).toEqual(range(RUN_EVENTS + 2, BATCH)
      .map((sourceSeq, index) => ["committed", RUN_EVENTS + 1 + index, sourceSeq, 0]));
    const gapRun = await readRun(runs.gap);
    expect(gapRun.nextEventSeq).toBe(RUN_EVENTS + 1 + BATCH);
    expect(gapRun.nativeSourceCursors?.[SOURCE]).toBeUndefined();
    // A different run with the same source holds sequence 1; this run's answer does not change.
    expect((await readTail(runs.control, 1))[0]).toEqual([1, 1]);
    expect(appended.summary.recounts).toBe(0);
    expectBoundedReads(appended.plans);
  });

  it("an exact replay on the gap run returns the stored rows, and a conflicting replay writes nothing", async () => {
    const before = await readRun(runs.gap);
    const replayed = await measure("gap-exact-replay", connection =>
      appendHeartbeatRunEventBatch(connection, batchOf(runs.gap, range(RUN_EVENTS + 2, 3))));
    expect(replayed.error).toBeUndefined();
    expect(receipts(replayed.result!)).toEqual(range(RUN_EVENTS + 2, 3)
      .map((sourceSeq, index) => ["duplicate", RUN_EVENTS + 1 + index, sourceSeq, 0]));
    expectBoundedReads(replayed.plans);
    const conflicting = await measure("gap-conflicting-replay", connection => appendHeartbeatRunEventBatch(connection,
      [nativeEvent(runs.gap, RUN_EVENTS + 2 + BATCH), nativeEvent(runs.gap, RUN_EVENTS + 3, 999)]));
    expect(String(conflicting.error)).toContain("native_event_replay_conflict");
    expectBoundedReads(conflicting.plans);
    expect(await readRun(runs.gap)).toEqual(before);
    expect(await readTail(runs.gap, RUN_EVENTS + 1 + BATCH)).toEqual([]);
  });

  it("a gap batch that fails before its commit stores nothing, and its resend commits the same receipts", async () => {
    const before = await readRun(runs.gap);
    const batch = range(RUN_EVENTS + 2 + BATCH, 3);
    await db.execute(sql.raw(`alter table heartbeat_run_events add constraint dedupe_plan_failure
      check (source_seq is distinct from ${batch[2]}) not valid`));
    try {
      await expect(appendHeartbeatRunEventBatch(measured, batchOf(runs.gap, batch))).rejects.toThrow();
    } finally {
      await db.execute(sql`alter table heartbeat_run_events drop constraint dedupe_plan_failure`);
    }
    expect(await readRun(runs.gap)).toEqual(before);
    const resent = await measure("gap-resend", connection => appendHeartbeatRunEventBatch(connection, batchOf(runs.gap, batch)));
    expect(receipts(resent.result!)).toEqual(batch.map((sourceSeq, index) => ["committed", before.nextEventSeq + index, sourceSeq, 0]));
    expectBoundedReads(resent.plans);
  });

  it("two writers appending the same gap stream store each source event once, in order", async () => {
    const first = RUN_EVENTS + 2;
    const stream = async (connection: typeof db) => {
      const out = [];
      for (let start = first; start < first + 5 * BATCH; start += BATCH) {
        out.push(...await appendHeartbeatRunEventBatch(connection, batchOf(runs.twoWriters, range(start, BATCH))));
      }
      return out;
    };
    const both = await measure("two-writers", connection => Promise.all([stream(connection), stream(otherWriter)]));
    expect(both.error).toBeUndefined();
    const [ours, theirs] = both.result!;
    for (let index = 0; index < 5 * BATCH; index += 1) {
      expect([ours[index]!.disposition, theirs[index]!.disposition].sort()).toEqual(["committed", "duplicate"]);
      expect(ours[index]!.row).toEqual(theirs[index]!.row);
      expect([ours[index]!.highestContiguousSourceSeq, theirs[index]!.highestContiguousSourceSeq]).toEqual([0, 0]);
    }
    expect(await readTail(runs.twoWriters, RUN_EVENTS + 1)).toEqual(range(first, 5 * BATCH)
      .map((sourceSeq, index) => [RUN_EVENTS + 1 + index, sourceSeq]));
    expectBoundedReads(both.plans);
  });

  it("sees source sequence 1 that another writer committed while the batch waited for the run lock", async () => {
    // The other writer holds the run row, stores sequence 1 and commits only after the batch asked for the lock.
    let release!: () => void, locked!: () => void;
    const released = new Promise<void>(resolve => { release = resolve; });
    const holding = new Promise<void>(resolve => { locked = resolve; });
    const holder = otherWriter.transaction(async tx => {
      await tx.execute(sql`select id from heartbeat_runs where id = ${runs.concurrentFirst} for update`);
      await tx.insert(heartbeatRunEvents).values({ companyId, agentId, runId: runs.concurrentFirst, seq: RUN_EVENTS + 1,
        eventType: "item.delta", stream: "system", level: "info", payload: { prpEvent: { sourceSeq: 1 } }, sourceInstanceId: SOURCE,
        sourceEventId: `${SOURCE}:1`, sourceSeq: 1, sourcePayloadSha256: nativeSha256({ sourceSeq: 1 }), protocolSchemaVersion: 1 });
      await tx.update(heartbeatRuns).set({ nextEventSeq: RUN_EVENTS + 2 }).where(eq(heartbeatRuns.id, runs.concurrentFirst));
      locked();
      await released;
    });
    await holding;
    const batch = measure("concurrent-first", connection =>
      appendHeartbeatRunEventBatch(connection, batchOf(runs.concurrentFirst, range(RUN_EVENTS + 2, BATCH))));
    await new Promise(resolve => setTimeout(resolve, 200));
    release();
    await holder;
    const appended = await batch;
    expect(appended.error).toBeUndefined();
    // 1..50001 are stored, so each new event is contiguous from 1 through itself.
    expect(receipts(appended.result!)).toEqual(range(RUN_EVENTS + 2, BATCH)
      .map((sourceSeq, index) => ["committed", RUN_EVENTS + 2 + index, sourceSeq, sourceSeq]));
    expect((await readRun(runs.concurrentFirst)).nativeSourceCursors).toEqual({ [SOURCE]: RUN_EVENTS + 1 + BATCH });
  });

  it("late sequence 1 recounts once, stores the cursor, and the stream continues in one statement", async () => {
    const before = await readRun(runs.gap);
    const highest = RUN_EVENTS + 1 + BATCH + 3;
    const late = await measure("late-first", connection => appendHeartbeatRunEventBatch(connection, batchOf(runs.gap, [1])));
    expect(receipts(late.result!)).toEqual([["committed", before.nextEventSeq, 1, highest]]);
    expect(late.summary.recounts).toBe(1);
    expect((await readRun(runs.gap)).nativeSourceCursors).toEqual({ [SOURCE]: highest });
    const continued = await measure("after-late-first", connection =>
      appendHeartbeatRunEventBatch(connection, batchOf(runs.gap, range(highest + 1, BATCH))));
    expect(receipts(continued.result!).map(receipt => receipt[3])).toEqual(range(highest + 1, BATCH));
    expect(continued.sent).toHaveLength(1);
    expectBoundedReads(continued.plans);
  });

  it("a writer whose owner was taken over before its gap batch appends nothing", async () => {
    const [issue] = await db.insert(issues).values({ companyId, title: "Owned run" }).returning();
    const issueId = issue!.id;
    await db.update(heartbeatRuns).set({ nativeIssueId: issueId }).where(eq(heartbeatRuns.id, runs.ownerLost));
    await db.insert(nativeRunFinalizations).values({ runId: runs.ownerLost, companyId, issueId, phase: "executing",
      controllerBootId: "boot-a", controllerGeneration: 1 });
    const owner = { authorityRunId: runs.ownerLost, bootId: "boot-a", generation: 1 };
    const before = await readRun(runs.ownerLost);
    // The takeover holds the owner row while the batch starts, then commits a new generation.
    let release!: () => void, locked!: () => void;
    const released = new Promise<void>(resolve => { release = resolve; });
    const holding = new Promise<void>(resolve => { locked = resolve; });
    const takeover = otherWriter.transaction(async tx => {
      await tx.update(nativeRunFinalizations).set({ controllerGeneration: 2 }).where(eq(nativeRunFinalizations.runId, runs.ownerLost));
      locked();
      await released;
    });
    await holding;
    const batch = measure("owner-lost", connection => appendHeartbeatRunEventBatch(connection,
      batchOf(runs.ownerLost, range(RUN_EVENTS + 2, BATCH)).map(input => ({ ...input, owner }))));
    await new Promise(resolve => setTimeout(resolve, 200));
    release();
    await takeover;
    const refused = await batch;
    expect(String(refused.error)).toContain("native_session_lease_lost");
    expect(await readRun(runs.ownerLost)).toEqual(before);
    expect(await readTail(runs.ownerLost, RUN_EVENTS + 1)).toEqual([]);
    expectBoundedReads(refused.plans);
  });

  it("an interior gap keeps its exact receipts", async () => {
    // 1..24999 and 25001..50000 are stored. The highest contiguous sequence is 24999 until 25000 arrives.
    const appended = await measure("interior-gap", connection =>
      appendHeartbeatRunEventBatch(connection, batchOf(runs.interior, range(RUN_EVENTS + 1, BATCH))));
    expect(receipts(appended.result!)).toEqual(range(RUN_EVENTS + 1, BATCH)
      .map((sourceSeq, index) => ["committed", RUN_EVENTS + index, sourceSeq, RUN_EVENTS / 2 - 1]));
    const filled = await appendHeartbeatRunEventBatch(measured, batchOf(runs.interior, [RUN_EVENTS / 2]));
    expect(filled[0]!.highestContiguousSourceSeq).toBe(RUN_EVENTS + BATCH);
  });

  it("keeps the exact receipts of out-of-order batches on short runs", async () => {
    const ids = [run(20), run(21)];
    await db.insert(heartbeatRuns).values(ids.map(id => ({ id, companyId, agentId, status: "running" })));
    expect((await appendHeartbeatRunEventBatch(measured, batchOf(ids[0]!, [3, 1, 2])))
      .map(receipt => receipt.highestContiguousSourceSeq)).toEqual([0, 1, 3]);
    expect((await appendHeartbeatRunEventBatch(measured, batchOf(ids[1]!, [2, 3])))
      .map(receipt => receipt.highestContiguousSourceSeq)).toEqual([0, 0]);
    expect((await appendHeartbeatRunEventBatch(measured, batchOf(ids[1]!, [1, 4])))
      .map(receipt => receipt.highestContiguousSourceSeq)).toEqual([3, 4]);
    expect((await readRun(ids[1]!)).nativeSourceCursors).toEqual({ [SOURCE]: 4 });
  });

  it("records the plans of reused generic plans, as production's prepared statements can get them", async () => {
    await measured.execute(sql`set plan_cache_mode = force_generic_plan`);
    try {
      const control = await measure("generic-control", connection =>
        appendHeartbeatRunEventBatch(connection, batchOf(runs.genericControl, range(RUN_EVENTS + 1, BATCH))));
      expect(receipts(control.result!).map(receipt => receipt[3])).toEqual(range(RUN_EVENTS + 1, BATCH));
      const gap = await measure("generic-gap", connection =>
        appendHeartbeatRunEventBatch(connection, batchOf(runs.genericGap, range(RUN_EVENTS + 2, BATCH))));
      expect(receipts(gap.result!).map(receipt => receipt[3])).toEqual(range(RUN_EVENTS + 2, BATCH).map(() => 0));
    } finally {
      await measured.execute(sql`set plan_cache_mode = force_custom_plan`);
    }
  });
});
