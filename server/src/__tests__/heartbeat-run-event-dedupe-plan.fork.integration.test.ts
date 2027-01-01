import { randomUUID } from "node:crypto";
import { mkdirSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { eq, sql } from "drizzle-orm";
import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations, runEventsDb } from "@paperclipai/db";
import { appendHeartbeatRunEventBatch } from "../services/heartbeat-run-events.js";
import { nativeSha256 } from "../services/native-runtime/canonical.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// What one batch append of a long run reads from heartbeat_run_events, statement by statement. Every
// statement the append sends runs under auto_explain (ANALYZE, BUFFERS), on one connection, with
// prepared statements on as in production. A lookup that reads 50 or more buffers of the run's events
// grows with the run: an index probe of one source sequence reads a few. Most cases plan each statement
// for its own values. Which plan a reused generic plan picks depends on the database's statistics; the
// last cases bound only the recount under generic plans and record the rest.
const support = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = support.supported ? describe : describe.skip;

const RUN_EVENTS = 50_000;
const BATCH = 20;
const EVENT_READ_BUDGET = 50;
const SOURCE = "native-writer";
const SHORT_RUNS = 2_000;
const SHORT_RUN_EVENTS = 10;

type PlanNode = Record<string, unknown> & { Plans?: PlanNode[] };
type Explained = {
  text: string; plan: PlanNode; generic: boolean; buffers: number; eventReads: number; recount: boolean; runRowUpdates: number;
};

const scans = new Set(["Seq Scan", "Index Scan", "Index Only Scan", "Bitmap Index Scan", "Bitmap Heap Scan", "Tid Scan"]);
const blocks = (node: PlanNode) => Number(node["Shared Hit Blocks"] ?? 0) + Number(node["Shared Read Blocks"] ?? 0);
/** The statement that appends one source event under the run lock (heartbeat-run-events.ts appendNativeSourceEvent). */
const lockedAppend = (plan: Explained) => plan.text.startsWith("with existing as");

describeEmbeddedPostgres("the event dedupe lookups of a batch append on a run with 50,000 events", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb>;
  let measuredOwner: ReturnType<typeof createDb>;
  let measured: ReturnType<typeof createDb>;
  let otherWriter: ReturnType<typeof createDb>;
  let measuredPid = 0;
  let eventIndexes = new Set<string>();
  // This invocation's own ids, on its own new database (dropped at the end; nothing is deleted).
  const companyId = randomUUID();
  const agentId = randomUUID();
  const runPrefix = randomUUID().slice(0, 24);
  const run = (ordinal: number) => `${runPrefix}${String(ordinal).padStart(12, "0")}`;
  // Each case has its own run, so any case runs alone.
  const runs = {
    control: run(10), gap: run(11), replay: run(12), resend: run(13), twoWriters: run(14), lateFirst: run(15),
    concurrentAutocommit: run(16), concurrentInTransaction: run(17), ownerLost: run(18), interior: run(19),
    genericControl: run(20), genericGap: run(21), reusedGap: run(22), reusedProgressGap: run(23), lostMidStream: run(24),
  };
  const withoutFirst = [runs.gap, runs.replay, runs.resend, runs.twoWriters, runs.lateFirst, runs.concurrentAutocommit,
    runs.concurrentInTransaction, runs.ownerLost, runs.genericGap, runs.reusedGap, runs.reusedProgressGap];
  const report: Record<string, unknown> = {};

  const nativeEvent = (runId: string, sourceSeq: number, payloadSeq = sourceSeq, eventType = "item.delta") => ({
    companyId, agentId, runId, eventType, stream: "system", level: "info", payload: { prpEvent: { sourceSeq: payloadSeq } },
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

  /** Seeds one run's source events as an older stream left them: event seq n holds the n-th source sequence. */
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
    // A generic plan shows the statement's parameters where a custom plan shows their values.
    const generic = /\$1\b/.test(JSON.stringify(parsed.Plan));
    return { text, plan: parsed.Plan, generic, buffers: blocks(parsed.Plan), eventReads, recount, runRowUpdates };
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
      generic: plans.filter(plan => plan.generic).length,
      recounts: plans.filter(plan => plan.recount).length,
      runRowUpdates: plans.reduce((sum, plan) => sum + plan.runRowUpdates, 0),
      buffers: plans.reduce((sum, plan) => sum + plan.buffers, 0),
      eventReads: plans.reduce((sum, plan) => sum + plan.eventReads, 0),
      maxEventReads: Math.max(0, ...plans.map(plan => plan.eventReads)),
      maxLockedAppendEventReads: Math.max(0, ...plans.filter(lockedAppend).map(plan => plan.eventReads)),
    };
    report[name] = { ...summary, sent, plans: plans.map(({ text, plan, generic, buffers, eventReads }) => ({ text, generic, buffers, eventReads, plan })) };
    log(`[dedupe-plan] ${name}: ${JSON.stringify(summary)}`);
    return { ...outcome, plans, sent, summary };
  };
  /** Each statement read fewer than 50 buffers of the run's events. */
  const expectBoundedReads = (plans: Explained[]) => {
    expect(plans.length).toBeGreaterThan(0);
    expect(plans.map(plan => [plan.text.slice(0, 80), plan.eventReads])
      .filter(([, eventReads]) => Number(eventReads) >= EVENT_READ_BUDGET)).toEqual([]);
  };

  /** Another connection holds rows in a transaction until released; `pid` is its backend. */
  const hold = async (work: (tx: typeof db) => Promise<void>) => {
    let release!: () => void, ready!: (pid: number) => void;
    const released = new Promise<void>(resolve => { release = resolve; });
    const holding = new Promise<number>(resolve => { ready = resolve; });
    const holder = otherWriter.transaction(async tx => {
      const [backend] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
      await work(tx as unknown as typeof db);
      ready(Number(backend!.pid));
      await released;
    });
    const pid = await Promise.race([holding, holder.then(() => { throw new Error("holder ended before holding"); })]);
    return { pid, release: () => { release(); return holder; } };
  };
  /** Waits until the measured connection is blocked behind `holderPid`, as the database reports it. */
  const blockedBehind = async (holderPid: number) => {
    const deadline = Date.now() + 15_000;
    for (;;) {
      const [row] = await db.execute<{ blocked: boolean }>(sql`
        select ${holderPid}::integer = any(pg_blocking_pids(${measuredPid}::integer)) as blocked`);
      if (row?.blocked) return;
      if (Date.now() > deadline) throw new Error(`measured connection ${measuredPid} never waited for ${holderPid}`);
      await new Promise(resolve => setTimeout(resolve, 10));
    }
  };
  /** Starts `append` while `held` holds its rows, proves it waited, then releases the holder. */
  const appendBehind = async <T>(held: Awaited<ReturnType<typeof hold>>, append: () => Promise<T>) => {
    let pending: Promise<T> | undefined;
    try {
      pending = append();
      await blockedBehind(held.pid);
    } finally {
      await held.release();
    }
    return pending;
  };

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-dedupe-plan-", { localOnly: true });
    db = createDb(temporary.connectionString);
    otherWriter = createDb(temporary.connectionString, { prepare: true });
    // This connection carries session-scoped auto_explain settings into every case. A 60 s idle
    // reap during the heavy seed below would replace it with a connection without them.
    measuredOwner = createDb(temporary.connectionString, { maxConnections: 1, prepare: true, idleTimeoutSeconds: 0 });
    measured = runEventsDb(measuredOwner);
    await measured.execute(sql`load 'auto_explain'`);
    for (const setting of ["auto_explain.log_min_duration = 0", "auto_explain.log_analyze = on", "auto_explain.log_buffers = on",
      "auto_explain.log_timing = off", "auto_explain.log_format = 'json'", "auto_explain.log_level = 'notice'",
      // The test database sends the client warnings only.
      "client_min_messages = notice", "plan_cache_mode = force_custom_plan"]) {
      await measured.execute(sql.raw(`set ${setting}`));
    }
    measuredPid = Number((await measured.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`))[0]!.pid);
    await db.insert(companies).values({ id: companyId, name: "Dedupe plan", issuePrefix: "DDP" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Dedupe agent" });
    await db.insert(heartbeatRuns).values(Object.values(runs).map(id => ({ id, companyId, agentId, status: "running" })));
    // Progress events wake the run's task only on a native run bound to one.
    const [task] = await db.insert(issues).values({ companyId, title: "Progress task" }).returning();
    await db.update(heartbeatRuns).set({ runtimeMode: "native", nativeIssueId: task!.id }).where(eq(heartbeatRuns.id, runs.reusedProgressGap));
    // Seeded rows carry the hash the product stores for the same payload.
    expect(nativeSha256({ sourceSeq: 12_345 })).toBe((await db.execute<{ hash: string }>(sql`
      select encode(sha256(convert_to('{"sourceSeq":12345}', 'UTF8')), 'hex') as hash`))[0]!.hash);
    // A control streamed 1..50000 in order and keeps its cursor. The other runs miss source sequence 1
    // (an attached successor starts above it) or one interior sequence, and have no cursor.
    for (const id of [runs.control, runs.genericControl, runs.lostMidStream]) {
      await seed(id, `select generate_series(1, ${RUN_EVENTS})`, RUN_EVENTS);
    }
    for (const id of withoutFirst) await seed(id, `select generate_series(2, ${RUN_EVENTS + 1})`, null);
    await seed(runs.interior, `select s from generate_series(1, ${RUN_EVENTS}) s where s <> ${RUN_EVENTS / 2}`, null);
    // Production holds many short runs beside the long ones. With these runs alone, every run_id would
    // look like a tenth of the table to the planner. Short runs of the same source name spread run_id.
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
  }, 240_000);

  afterAll(async () => {
    const out = process.env.PAPERCLIP_EVENT_DEDUPE_PLAN_OUT;
    if (out) {
      mkdirSync(out, { recursive: true });
      writeFileSync(join(out, "dedupe-plan.json"), `${JSON.stringify(report, null, 2)}\n`);
    }
    await measuredOwner?.$client.end({ timeout: 1 });
    await otherWriter?.$client.end({ timeout: 1 });
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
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

  it("an exact replay on a gap run returns the stored rows, and a conflicting replay writes nothing", async () => {
    const before = await readRun(runs.replay);
    // Stored source sequence s is event seq s - 1.
    const replayed = await measure("gap-exact-replay", connection =>
      appendHeartbeatRunEventBatch(connection, batchOf(runs.replay, range(RUN_EVENTS - 1, 3))));
    const conflicting = await measure("gap-conflicting-replay", connection => appendHeartbeatRunEventBatch(connection,
      [nativeEvent(runs.replay, RUN_EVENTS + 2), nativeEvent(runs.replay, RUN_EVENTS, 999)]));
    expect(replayed.error).toBeUndefined();
    expect(receipts(replayed.result!)).toEqual(range(RUN_EVENTS - 1, 3).map(sourceSeq => ["duplicate", sourceSeq - 1, sourceSeq, 0]));
    expect(String(conflicting.error)).toContain("native_event_replay_conflict");
    expect(await readRun(runs.replay)).toEqual(before);
    expect(await readTail(runs.replay, RUN_EVENTS + 1)).toEqual([]);
    expect(replayed.summary.recounts + conflicting.summary.recounts).toBe(0);
    expectBoundedReads(replayed.plans);
    expectBoundedReads(conflicting.plans);
  });

  it("a gap batch that fails before its commit stores nothing, and its resend commits the same receipts", async () => {
    const before = await readRun(runs.resend);
    const batch = range(RUN_EVENTS + 2, 3);
    await db.execute(sql.raw(`alter table heartbeat_run_events add constraint dedupe_plan_failure
      check (source_seq is distinct from ${batch[2]}) not valid`));
    try {
      await expect(appendHeartbeatRunEventBatch(measured, batchOf(runs.resend, batch))).rejects.toThrow();
    } finally {
      await db.execute(sql`alter table heartbeat_run_events drop constraint dedupe_plan_failure`);
    }
    expect(await readRun(runs.resend)).toEqual(before);
    expect(await readTail(runs.resend, before.nextEventSeq)).toEqual([]);
    const resent = await measure("gap-resend", connection => appendHeartbeatRunEventBatch(connection, batchOf(runs.resend, batch)));
    expect(receipts(resent.result!)).toEqual(batch.map((sourceSeq, index) => ["committed", before.nextEventSeq + index, sourceSeq, 0]));
    const replayed = await appendHeartbeatRunEventBatch(measured, batchOf(runs.resend, batch));
    expect(receipts(replayed)).toEqual(batch.map((sourceSeq, index) => ["duplicate", before.nextEventSeq + index, sourceSeq, 0]));
    expect(resent.summary.recounts).toBe(0);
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
    expect(both.summary.recounts).toBe(0);
    expectBoundedReads(both.plans);
  });

  it("late sequence 1 reads the stored events once, stores the cursor, and the stream continues in one statement", async () => {
    const late = await measure("late-first", connection => appendHeartbeatRunEventBatch(connection, batchOf(runs.lateFirst, [1])));
    expect(receipts(late.result!)).toEqual([["committed", RUN_EVENTS + 1, 1, RUN_EVENTS + 1]]);
    expect((await readRun(runs.lateFirst)).nativeSourceCursors).toEqual({ [SOURCE]: RUN_EVENTS + 1 });
    const continued = await measure("after-late-first", connection =>
      appendHeartbeatRunEventBatch(connection, batchOf(runs.lateFirst, range(RUN_EVENTS + 2, BATCH))));
    expect(receipts(continued.result!).map(receipt => receipt[3])).toEqual(range(RUN_EVENTS + 2, BATCH));
    // Sequence 1 joins it to the stored events: the append that stores it reads them once.
    expect(late.plans.filter(plan => lockedAppend(plan) && plan.eventReads >= EVENT_READ_BUDGET).length).toBeLessThanOrEqual(1);
    expect(continued.sent).toHaveLength(1);
    expectBoundedReads(continued.plans);
  });

  it.each([
    ["autocommit", "concurrentAutocommit"],
    ["inside a caller's transaction", "concurrentInTransaction"],
  ] as const)("sees source sequence 1 that another writer committed while the batch waited for the run lock (%s)", async (mode, key) => {
    const runId = runs[key];
    // The other writer holds the run row and stores sequence 1 without a cursor; the batch must find it after the lock.
    const held = await hold(async tx => {
      await tx.execute(sql`select id from heartbeat_runs where id = ${runId} for update`);
      await tx.insert(heartbeatRunEvents).values({ companyId, agentId, runId, seq: RUN_EVENTS + 1,
        eventType: "item.delta", stream: "system", level: "info", payload: { prpEvent: { sourceSeq: 1 } }, sourceInstanceId: SOURCE,
        sourceEventId: `${SOURCE}:1`, sourceSeq: 1, sourcePayloadSha256: nativeSha256({ sourceSeq: 1 }), protocolSchemaVersion: 1 });
      await tx.update(heartbeatRuns).set({ nextEventSeq: RUN_EVENTS + 2 }).where(eq(heartbeatRuns.id, runId));
    });
    const batch = batchOf(runId, range(RUN_EVENTS + 2, BATCH));
    const appended = await appendBehind(held, () => measure(`concurrent-first-${key}`, connection => mode === "autocommit"
      ? appendHeartbeatRunEventBatch(connection, batch)
      : connection.transaction(tx => appendHeartbeatRunEventBatch(tx as unknown as typeof db, batch))));
    expect(appended.error).toBeUndefined();
    // 1..50001 are stored, so each new event is contiguous from 1 through itself.
    expect(receipts(appended.result!)).toEqual(range(RUN_EVENTS + 2, BATCH)
      .map((sourceSeq, index) => ["committed", RUN_EVENTS + 2 + index, sourceSeq, sourceSeq]));
    expect((await readRun(runId)).nativeSourceCursors).toEqual({ [SOURCE]: RUN_EVENTS + 1 + BATCH });
  });

  it("a writer whose owner is taken over while its gap batch waits appends nothing", async () => {
    const [issue] = await db.insert(issues).values({ companyId, title: "Owned run" }).returning();
    await db.update(heartbeatRuns).set({ nativeIssueId: issue!.id }).where(eq(heartbeatRuns.id, runs.ownerLost));
    await db.insert(nativeRunFinalizations).values({ runId: runs.ownerLost, companyId, issueId: issue!.id, phase: "executing",
      controllerBootId: "boot-a", controllerGeneration: 1 });
    const owner = { authorityRunId: runs.ownerLost, bootId: "boot-a", generation: 1 };
    const before = await readRun(runs.ownerLost);
    // A takeover locks the run's coordinator FOR UPDATE before it rewrites the boot or generation; the append's
    // FOR KEY SHARE pin waits for that lock, not for an update of the generation alone.
    const held = await hold(async tx => {
      await tx.execute(sql`select run_id from native_run_finalizations where run_id = ${runs.ownerLost} for update`);
      await tx.update(nativeRunFinalizations).set({ controllerGeneration: 2 }).where(eq(nativeRunFinalizations.runId, runs.ownerLost));
    });
    const refused = await appendBehind(held, () => measure("owner-lost", connection => appendHeartbeatRunEventBatch(connection,
      batchOf(runs.ownerLost, range(RUN_EVENTS + 2, BATCH)).map(input => ({ ...input, owner })))));
    expect(String(refused.error)).toContain("native_session_lease_lost");
    expect(await readRun(runs.ownerLost)).toEqual(before);
    expect(await readTail(runs.ownerLost, RUN_EVENTS + 1)).toEqual([]);
    expectBoundedReads(refused.plans);
  });

  it("an interior gap is read once, then each later event reads only its own neighbours", async () => {
    // 1..24999 and 25001..50000 are stored, from a server that kept no cursor across a gap. The highest
    // contiguous sequence is 24999 until 25000 arrives. The first append may read the source once to find
    // that; every later one may not.
    const appended = await measure("interior-gap", connection =>
      appendHeartbeatRunEventBatch(connection, batchOf(runs.interior, range(RUN_EVENTS + 1, BATCH))));
    expect(receipts(appended.result!)).toEqual(range(RUN_EVENTS + 1, BATCH)
      .map((sourceSeq, index) => ["committed", RUN_EVENTS + index, sourceSeq, RUN_EVENTS / 2 - 1]));
    const later = await measure("interior-gap-later", connection =>
      appendHeartbeatRunEventBatch(connection, batchOf(runs.interior, range(RUN_EVENTS + 1 + BATCH, BATCH))));
    expect(receipts(later.result!).map(receipt => receipt[3])).toEqual(range(0, BATCH).map(() => RUN_EVENTS / 2 - 1));
    const filled = await measure("interior-gap-filled", connection =>
      appendHeartbeatRunEventBatch(connection, batchOf(runs.interior, [RUN_EVENTS / 2])));
    expect(filled.result![0]!.highestContiguousSourceSeq).toBe(RUN_EVENTS + 2 * BATCH);
    const continued = await measure("interior-gap-continued", connection =>
      appendHeartbeatRunEventBatch(connection, batchOf(runs.interior, range(RUN_EVENTS + 1 + 2 * BATCH, BATCH))));
    expect(receipts(continued.result!).map(receipt => receipt[3])).toEqual(range(RUN_EVENTS + 1 + 2 * BATCH, BATCH));
    expect(appended.plans.filter(plan => plan.eventReads >= EVENT_READ_BUDGET).length).toBeLessThanOrEqual(1);
    expectBoundedReads(later.plans);
    expect(continued.sent).toHaveLength(1);
    expectBoundedReads(continued.plans);
  });

  it("a stream that loses one event keeps its acknowledgement below the gap without reading the run's events", async () => {
    // The run streamed 1..50000 in order and keeps its cursor. Event 50001 is lost; the stream goes on.
    const appended = await measure("lost-mid-stream", connection =>
      appendHeartbeatRunEventBatch(connection, batchOf(runs.lostMidStream, range(RUN_EVENTS + 2, BATCH))));
    expect(receipts(appended.result!)).toEqual(range(RUN_EVENTS + 2, BATCH)
      .map((sourceSeq, index) => ["committed", RUN_EVENTS + 1 + index, sourceSeq, RUN_EVENTS]));
    const resent = await measure("lost-mid-stream-resent", connection =>
      appendHeartbeatRunEventBatch(connection, batchOf(runs.lostMidStream, [RUN_EVENTS + 1])));
    expect(receipts(resent.result!)).toEqual([["committed", RUN_EVENTS + 1 + BATCH, RUN_EVENTS + 1, RUN_EVENTS + 1 + BATCH]]);
    expect((await readRun(runs.lostMidStream)).nativeSourceCursors).toEqual({ [SOURCE]: RUN_EVENTS + 1 + BATCH });
    const continued = await measure("lost-mid-stream-continued", connection =>
      appendHeartbeatRunEventBatch(connection, batchOf(runs.lostMidStream, range(RUN_EVENTS + 2 + BATCH, BATCH))));
    expect(receipts(continued.result!).map(receipt => receipt[3])).toEqual(range(RUN_EVENTS + 2 + BATCH, BATCH));
    expect(continued.sent).toHaveLength(1);
    expect(appended.summary.recounts + resent.summary.recounts).toBe(0);
    expectBoundedReads(appended.plans);
    expectBoundedReads(resent.plans);
    expectBoundedReads(continued.plans);
  });

  it("keeps the exact receipts of out-of-order batches on short runs", async () => {
    const ids = [run(30), run(31)];
    await db.insert(heartbeatRuns).values(ids.map(id => ({ id, companyId, agentId, status: "running" })));
    expect((await appendHeartbeatRunEventBatch(measured, batchOf(ids[0]!, [3, 1, 2])))
      .map(receipt => receipt.highestContiguousSourceSeq)).toEqual([0, 1, 3]);
    expect((await appendHeartbeatRunEventBatch(measured, batchOf(ids[1]!, [2, 3])))
      .map(receipt => receipt.highestContiguousSourceSeq)).toEqual([0, 0]);
    expect((await appendHeartbeatRunEventBatch(measured, batchOf(ids[1]!, [1, 4])))
      .map(receipt => receipt.highestContiguousSourceSeq)).toEqual([3, 4]);
    expect((await readRun(ids[1]!)).nativeSourceCursors).toEqual({ [SOURCE]: 4 });
  });

  it("does not recount a gap run under generic plans, and records what each statement reads", async () => {
    await measured.execute(sql`set plan_cache_mode = force_generic_plan`);
    try {
      const control = await measure("generic-control", connection =>
        appendHeartbeatRunEventBatch(connection, batchOf(runs.genericControl, range(RUN_EVENTS + 1, BATCH))));
      expect(receipts(control.result!).map(receipt => receipt[3])).toEqual(range(RUN_EVENTS + 1, BATCH));
      const gap = await measure("generic-gap", connection =>
        appendHeartbeatRunEventBatch(connection, batchOf(runs.genericGap, range(RUN_EVENTS + 2, BATCH))));
      expect(receipts(gap.result!).map(receipt => receipt[3])).toEqual(range(RUN_EVENTS + 2, BATCH).map(() => 0));
      expect(gap.summary.generic).toBeGreaterThan(0);
      expect(gap.summary.recounts).toBe(0);
      expectBoundedReads(gap.plans.filter(lockedAppend));
    } finally {
      await measured.execute(sql`set plan_cache_mode = force_custom_plan`);
    }
  });

  it.each([
    ["deltas", "reusedGap", "item.delta"],
    ["progress events that wake the task", "reusedProgressGap", "tool.execution.progressed"],
  ] as const)("does not recount a gap run once prepared statements reuse their plans (%s)", async (_label, key, eventType) => {
    const runId = runs[key];
    // Production's default: the database picks a generic plan once it costs no more than the custom ones.
    await measured.execute(sql`set plan_cache_mode = auto`);
    try {
      for (let batch = 0; batch < 5; batch += 1) {
        const first = RUN_EVENTS + 2 + batch * BATCH;
        const appended = await measure(`reused-${key}-${batch}`, connection => appendHeartbeatRunEventBatch(connection,
          range(first, BATCH).map(sourceSeq => nativeEvent(runId, sourceSeq, sourceSeq, eventType))));
        expect(appended.error).toBeUndefined();
        expect(receipts(appended.result!)).toEqual(range(first, BATCH)
          .map((sourceSeq, index) => ["committed", first - 1 + index, sourceSeq, 0]));
        expect(appended.summary.recounts).toBe(0);
        expectBoundedReads(appended.plans.filter(lockedAppend));
      }
    } finally {
      await measured.execute(sql`set plan_cache_mode = force_custom_plan`);
    }
  });
});
