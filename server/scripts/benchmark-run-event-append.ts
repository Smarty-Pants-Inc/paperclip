/**
 * What one appended run event costs: statements, wall time, CPU and allocation.
 *
 * It drives the real append path on a local PostgreSQL:
 *
 * - `native-stream`: one native run. A runner stream appends its events one
 *   after another through `PaperclipControlPlanePort.appendEvent`, which is
 *   what the session runtime calls for every PRP event.
 * - `native-burst`: RUNS native runs streaming at the same time, each one in
 *   order, on one connection pool.
 * - `ordinary`: adapter log events through `appendHeartbeatRunEvent`.
 * - `span` / `span-batch`: identical deterministic spans, through the trace's
 *   single sink / bounded batch sink, spread across RUNS. Both drive the entire
 *   span write path: trace.end -> run-output -> lifecycle sanitizing -> SQL ->
 *   live publication, with real instance settings and local log handles (no
 *   stubbed step in that path). The final failed span drains each run before
 *   measurement stops; setup and finish/root are outside the sample.
 *
 * SCENARIOS=span,span-batch selects just the free span comparison. Each pass
 * reports raw counts/times, exact stored-content hashes and gapless seq proof.
 * DB active time, run-row updates and WAL are read outside the measured window.
 * All pool backends and the observer force a statistics flush. active_time
 * includes the small, fixed statistics-query/flush overhead, not just inserts
 * (https://www.postgresql.org/docs/18/monitoring-stats.html, read 2026-12-06).
 *
 * Seven of ten native events are text deltas. The other three are progress
 * events (`tool.execution.started`, `tool.execution.completed`,
 * `item.completed`), which also wake the chat progress queue.
 *
 * Statements are counted in the driver, so the count includes BEGIN, COMMIT
 * and SAVEPOINT. CPU is the whole process (`process.cpuUsage`); busy time is
 * the main thread only (event loop utilization). Allocated bytes are V8's
 * `total_allocated_bytes` and are omitted on a Node.js without that counter.
 *
 *   TSX_DISABLE_CACHE=1 pnpm --filter @paperclipai/server exec tsx scripts/benchmark-run-event-append.ts
 *
 * TSX_DISABLE_CACHE keeps tsx from scanning its shared cache directory while
 * the first passes run, which otherwise shows up as allocation and CPU here.
 *
 * To compare with another revision in the same process, in alternating
 * passes, write that revision's two modules next to the current ones first:
 *
 *   git show <base>:server/src/services/heartbeat-run-events.ts \
 *     > server/src/services/heartbeat-run-events.baseline.ts
 *   git show <base>:server/src/services/native-runtime/paperclip-control-plane-port.ts \
 *     | sed 's#"../heartbeat-run-events.js"#"../heartbeat-run-events.baseline.js"#' \
 *     > server/src/services/native-runtime/paperclip-control-plane-port.baseline.ts
 *
 * Optional: EVENTS (default 2000 per pass and scenario), PASSES (3 per
 * implementation), RUNS (8), TEXT_BYTES (96), HISTORY (0 events already
 * retained in each run). Delete the baseline copies afterwards.
 */
import assert from "node:assert/strict";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { existsSync, mkdtempSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { PerformanceObserver, performance, type PerformanceEntry } from "node:perf_hooks";
import { fileURLToPath } from "node:url";
import v8 from "node:v8";
import vm from "node:vm";
import { eq, sql as drizzleSql } from "drizzle-orm";
import { companies, completionContracts, createDb, heartbeatRunEvents, heartbeatRuns, issues,
  startEmbeddedPostgresTestDatabase } from "../../packages/db/src/index.js";
import { createAgentLifecycle } from "../src/services/agent-lifecycle.js";
import * as currentEvents from "../src/services/heartbeat-run-events.js";
import * as currentPort from "../src/services/native-runtime/paperclip-control-plane-port.js";
import type { PrpEvent } from "../src/vendor/paperclip-runner/index.js";
import { createNativeRunTrace, type NativeRunHistoricalSpan } from "../src/services/native-runtime/native-run-trace.js";
import type { AdapterRuntimeEvent } from "../src/adapters/index.js";
import { readRunFailureStage } from "../src/services/run-failure-stage.js";
import { summarizeStartupReuse } from "../../packages/adapter-utils/src/startup-reuse.js";
import { runSpans, spanTraceStartMs, type BaselineRun } from "../../tests/restart-chaos/ttft-baseline-stats.js";
import { traceStartMs } from "../../tests/restart-chaos/wave-speed.js";
import { runTiming } from "../../scripts/scale-ramp/workload.js";
import { createHeartbeatLifecycle, type HeartbeatLifecycleDependencies } from "../src/services/heartbeat/run-lifecycle.js";
import { createHeartbeatRunOutput } from "../src/services/heartbeat/run-output.js";
import { createAgentIdentityRedactor } from "../src/services/agent-identity-redaction.js";
import { createDurableRunLogStore } from "../src/services/run-log-store.js";
import { instanceSettingsService } from "../src/services/instance-settings.js";
import { subscribeCompanyLiveEvents } from "../src/services/live-events.js";

type Implementation = { label: string; events: typeof currentEvents; port: typeof currentPort };
const size = (name: string, fallback: number) => Number(process.env[name] ?? fallback);
const EVENTS = size("EVENTS", 2000), PASSES = size("PASSES", 3), RUNS = size("RUNS", 8);
const TEXT_BYTES = size("TEXT_BYTES", 96), HISTORY = size("HISTORY", 0);
process.env.PAPERCLIP_SECRETS_MASTER_KEY ??= randomBytes(32).toString("base64");

const baselineEvents = fileURLToPath(new URL("../src/services/heartbeat-run-events.baseline.ts", import.meta.url));
const baselinePort = fileURLToPath(new URL("../src/services/native-runtime/paperclip-control-plane-port.baseline.ts", import.meta.url));
const implementations: Implementation[] = [{ label: "current", events: currentEvents, port: currentPort }];
if (existsSync(baselineEvents) && existsSync(baselinePort)) {
  implementations.unshift({ label: "baseline", events: await import(baselineEvents), port: await import(baselinePort) });
}

const keepAlive = setInterval(() => {}, 1_000);
const temporary = await startEmbeddedPostgresTestDatabase("run-event-append-");
const CONNECTIONS = size("CONNECTIONS", RUNS);
const db = createDb(temporary.connectionString, { maxConnections: CONNECTIONS });
const observerUrl = new URL(temporary.connectionString);
const databaseName = decodeURIComponent(observerUrl.pathname.slice(1));
const observer = createDb(observerUrl.toString(), { maxConnections: 1 });
async function databaseStats() {
  // Hold all connections together so no backend can be selected twice.
  const connections = await Promise.all(Array.from({ length: CONNECTIONS }, () => db.$client.reserve()));
  try {
    await Promise.all(connections.map(connection => connection`select pg_stat_force_next_flush()`));
  } finally {
    for (const connection of connections) connection.release();
  }
  await observer.execute(drizzleSql`select pg_stat_force_next_flush()`);
  const [stats] = await observer.execute<{ activeTimeMs: number; updates: number; hotUpdates: number; lsn: string }>(drizzleSql`
    select d.active_time as "activeTimeMs", coalesce(t.n_tup_upd, 0)::float8 as updates,
      coalesce(t.n_tup_hot_upd, 0)::float8 as "hotUpdates", pg_current_wal_insert_lsn()::text as lsn
    from pg_stat_database d left join pg_stat_all_tables t
      on t.relid = 'heartbeat_runs'::regclass
    where d.datname = ${databaseName}
  `);
  assert(stats);
  return stats;
}
// postgres.js reads this hook for every statement it sends, on every connection.
const sent = { statements: 0, control: 0 };
(db.$client.options as { debug?: unknown }).debug = (_connection: number, text: string) => {
  sent.statements += 1;
  if (/^\s*(begin|commit|rollback|savepoint|release)\b/i.test(text)) sent.control += 1;
};
// Collections are attributed by their own start time, not by when the
// observer delivers them: delivery is asynchronous and can lag the append.
let collections: PerformanceEntry[] = [];
const gcObserver = new PerformanceObserver(list => { collections.push(...list.getEntries()); });
gcObserver.observe({ entryTypes: ["gc"] });
function collectionsBetween(start: number, end: number) {
  collections.push(...gcObserver.takeRecords());
  const within = collections.filter(entry => entry.startTime >= start && entry.startTime <= end);
  collections = collections.filter(entry => entry.startTime > end);
  return { count: within.length, ms: within.reduce((sum, entry) => sum + entry.duration, 0) };
}
const allocated = () => (v8.getHeapStatistics() as { total_allocated_bytes?: number }).total_allocated_bytes;
// A full collection before each pass, without a command-line flag, so that
// garbage from the pass before is not collected inside this one.
v8.setFlagsFromString("--expose-gc");
const collectGarbage = vm.runInNewContext("gc") as () => void;

try {
  const [company] = await db.insert(companies).values({ name: "Append", issuePrefix: "APD" }).returning();
  const agent = { id: randomUUID() };
  await createAgentLifecycle(db).requestHire(company!.id, { id: agent.id, name: "Native", role: "engineer", status: "idle",
    adapterType: "codex_local", adapterConfig: {}, runtimeConfig: {}, permissions: {} }, { runnerResolved: true });
  const [issue] = await db.insert(issues).values({ companyId: company!.id, title: "Streaming task", status: "in_progress",
    assigneeAgentId: agent.id }).returning();
  const contractSha = "run-event-append-benchmark";
  const [contract] = await db.insert(completionContracts).values({ companyId: company!.id, issueId: issue!.id, revision: 1,
    schemaVersion: "paperclip.completion-contract.v1", policyVersion: "benchmark", risk: "standard",
    completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
    contractJson: { revision: "benchmark", objective: "Benchmark", criteria: [{ id: "objective", requirement: "Append" }] },
    canonicalSha256: contractSha, createdByActorType: "system", createdByActorId: "benchmark" }).returning();
  const text = randomBytes(Math.ceil(TEXT_BYTES * 0.75)).toString("base64").slice(0, TEXT_BYTES);

  async function seedHistory(runId: string, sourceInstanceId: string | null) {
    for (let start = 1; start <= HISTORY; start += 500) {
      await db.insert(heartbeatRunEvents).values(Array.from({ length: Math.min(500, HISTORY - start + 1) }, (_, index) => ({
        companyId: company!.id, agentId: agent.id, runId, seq: start + index, eventType: "item.delta",
        ...(sourceInstanceId ? { sourceInstanceId, sourceSeq: start + index, sourceEventId: `${sourceInstanceId}:${start + index}` } : {}),
      })));
    }
    if (HISTORY) await db.update(heartbeatRuns).set({ nextEventSeq: HISTORY + 1 }).where(eq(heartbeatRuns.id, runId));
  }

  async function nativeRun(implementation: Implementation) {
    const runId = randomUUID(), sessionId = randomUUID(), runnerId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: company!.id, agentId: agent.id, status: "running",
      runtimeMode: "native", nativeIssueId: issue!.id, issueId: issue!.id, nativeSessionId: sessionId, runnerInstanceId: runnerId,
      completionContractId: contract!.id, completionContractSha256: contractSha, contextSnapshot: { issueId: issue!.id } });
    await seedHistory(runId, runnerId);
    const identity = { companyId: company!.id, issueId: issue!.id, runId, agentId: agent.id, sessionId };
    const port = new implementation.port.PaperclipControlPlanePort(db, { ...identity, completionContractId: contract!.id,
      completionContractSha256: contractSha, sourceInstanceId: runnerId, controlPlaneSourceInstanceId: `control-${runId}` });
    await port.openRun({ identity, backendKind: "mock", sourceInstanceId: runnerId } as Parameters<typeof port.openRun>[0]);
    const event = (ordinal: number): PrpEvent => {
      const sourceSeq = HISTORY + ordinal, step = ordinal % 10;
      const base = { schema: "paperclip.prp.event.v1" as const, sourceEventId: `${runnerId}:${sourceSeq}`, sourceSeq,
        sourceInstanceId: runnerId, sourceKind: "runner" as const, runId, normalizedSessionId: sessionId,
        turnId: "turn-1", schemaVersion: 1 as const, priority: 1, emittedAt: new Date().toISOString() };
      if (step < 7) return { ...base, itemId: "message-1", eventType: "item.delta", payload: { kind: "agentMessage", text } } as PrpEvent;
      if (step === 9) return { ...base, itemId: `command-${ordinal}`, eventType: "item.completed",
        payload: { kind: "commandExecution", item: { type: "command", id: `command-${ordinal}`, output: text } } } as PrpEvent;
      return { ...base, itemId: `tool-${ordinal}`, eventType: step === 7 ? "tool.execution.started" : "tool.execution.completed",
        payload: { schema: "paperclip.tool.execution.v1", executionId: `tool-${ordinal - (step === 7 ? 0 : 1)}`, transport: "builtin",
          operation: "execute", name: "shell", target: null, namespace: null, readOnly: true,
          status: step === 7 ? "running" : "completed", durationMs: step === 7 ? null : 12, exitCode: step === 7 ? null : 0,
          progress: null, output: text, outputBytes: text.length, outputTruncated: false,
          outputDigest: `sha256:${"a".repeat(64)}` } } as PrpEvent;
    };
    return { runId, append: async (count: number) => {
      for (let ordinal = 1; ordinal <= count; ordinal++) {
        const receipt = await port.appendEvent(event(ordinal));
        assert.equal(receipt.disposition, "committed");
        assert.equal(receipt.highestContiguousSourceSeq, HISTORY + ordinal);
      }
    } };
  }

  async function ordinaryRun(implementation: Implementation) {
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: company!.id, agentId: agent.id, status: "running" });
    await seedHistory(runId, null);
    return { runId, append: async (count: number) => {
      for (let ordinal = 1; ordinal <= count; ordinal++) {
        const receipt = await implementation.events.appendHeartbeatRunEvent(db, { companyId: company!.id, runId, agentId: agent.id,
          eventType: "adapter.output", stream: "stdout", level: "info", message: text, payload: { chunk: ordinal } });
        assert.equal(receipt.row.seq, HISTORY + ordinal);
      }
    } };
  }

  const SPAN_ORIGIN = 1_800_000_000_000;
  const defaultSpanNames = ["tool.execute", "execution.plugin_dispatch", "runner.event.persist", "heartbeat.prepare.run_output",
    "runner.process.launch", "runner.session.startup", "heartbeat.queue", "task.time_to_first_token",
    "task.time_to_first_agent_activity", "provider.session.load"];
  // Optional read-only name/count export. Values are extracted by code, not
  // copied into source; timings/arrival density are deliberately not inferred.
  const spanNames = process.env.SPAN_PROFILE
    ? readFileSync(process.env.SPAN_PROFILE, "utf8").trim().split(/\r?\n/).flatMap(line => {
        if (line.startsWith("RUNS ")) return [];
        const [name, count] = line.trim().split(/\s+/);
        assert(name && Number.isSafeInteger(Number(count)) && Number(count) > 0, "Invalid span name/count profile");
        return Array<string>(Number(count)).fill(name);
      })
    : defaultSpanNames;
  assert(spanNames.length > 0);
  function spanRecord(ordinal: number, count: number): NativeRunHistoricalSpan {
    // Child-before-parent failure evidence also checks the production DB reader.
    const name = ordinal === count ? "runner.ingress.acquire" : ordinal === count - 1
      ? "runner.transport.connect" : spanNames[process.env.SPAN_PROFILE
        ? Math.floor((ordinal - 1) * spanNames.length / (count - 2)) : (ordinal - 1) % spanNames.length]!;
    return { name, parentName: "task.provider_session", startedAtMs: SPAN_ORIGIN + ordinal * 2,
      endedAtMs: SPAN_ORIGIN + ordinal * 2 + 1, outcome: ordinal >= count - 1 ? "failed" : "ok",
      attributes: { phase: "benchmark", ordinal } };
  }
  const spanLogStore = createDurableRunLogStore({ basePath: mkdtempSync(join(tmpdir(), "span-bench-logs-")) });
  const instanceSettings = instanceSettingsService(db);
  const getCurrentUserRedactionOptions = async () => ({ enabled: (await instanceSettings.getGeneral()).censorUsernameInLogs });
  // Append-only use of the lifecycle: unrelated services are never invoked.
  // The only dependency used by either append is the real settings reader.
  const lifecycle = createHeartbeatLifecycle(db, { getCurrentUserRedactionOptions } as HeartbeatLifecycleDependencies);
  async function spanRun(implementation: Implementation, batch: boolean, count: number) {
    assert.equal(implementation.label, "current", "Whole-path span comparison uses the current single/batch gateways");
    const runId = randomUUID();
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId: company!.id, agentId: agent.id,
      status: "running", errorCode: "native_session_interrupted" }).returning();
    await seedHistory(runId, null);
    const output = createHeartbeatRunOutput(db, { run: run!, runId, issueId: null, runLogStore: spanLogStore,
      identityRedactor: createAgentIdentityRedactor(), secretKeys: new Set(), appendRunEvent: lifecycle.appendRunEvent,
      ...(batch ? { appendRunEvents: lifecycle.appendRunEvents } : {}), getCurrentUserRedactionOptions });
    const sinks = await output.begin(run!);
    const live: Record<string, unknown>[] = [];
    const unsubscribe = subscribeCompanyLiveEvents(company!.id, event => {
      if (event.type === "heartbeat.run.event" && event.payload.runId === runId) live.push(event.payload);
    });
    const expected: AdapterRuntimeEvent[] = [];
    const inMemory: AdapterRuntimeEvent[] = [];
    const single = async (event: AdapterRuntimeEvent) => {
      inMemory.push(event);
      expected.push(event);
      await sinks.onAdapterEvent(event);
    };
    const trace = createNativeRunTrace({ runId, startedAtMs: SPAN_ORIGIN, onEvent: single,
      ...(batch ? { onEvents: async (events: AdapterRuntimeEvent[]) => {
        inMemory.push(...events);
        expected.push(...events);
        await sinks.onAdapterEvents!(events);
      } } : {}),
    });
    // Open scopes during setup so the measured call is exactly end() through
    // sanitization, persistence and publication, including all batch drains.
    const spans = Array.from({ length: count }, (_, index) => {
      const record = spanRecord(index + 1, count);
      return { record, scope: trace.start(record.name, { parentName: record.parentName,
        startedAtMs: record.startedAtMs, attributes: record.attributes }) };
    });
    return { runId, expected, inMemory, live, finish: async () => {
      await trace.finish("ok");
      unsubscribe();
      await spanLogStore.finalize(output.handle!);
    }, append: async (_count: number) => {
      for (const { record, scope } of spans) await trace.end(scope, { endedAtMs: record.endedAtMs, outcome: record.outcome });
    } };
  }

  const scenarios = {
    "native-stream": async (implementation: Implementation) => [{ run: await nativeRun(implementation), events: EVENTS }],
    "native-burst": async (implementation: Implementation) => Promise.all(Array.from({ length: RUNS }, async () =>
      ({ run: await nativeRun(implementation), events: Math.ceil(EVENTS / RUNS) }))),
    ordinary: async (implementation: Implementation) => [{ run: await ordinaryRun(implementation), events: EVENTS }],
    span: async (implementation: Implementation) => spanStreams(implementation, false),
    "span-batch": async (implementation: Implementation) => spanStreams(implementation, true),
  };

  async function spanStreams(implementation: Implementation, batch: boolean) {
    return Promise.all(Array.from({ length: RUNS }, async (_, index) => {
      const count = Math.floor(EVENTS / RUNS) + (index < EVENTS % RUNS ? 1 : 0);
      return { run: await spanRun(implementation, batch, count), events: count };
    }));
  }
  const contentByRunIndex = new Map<number, string>();
  const proofs: Array<{ scenario: string; runIndex: number; records: number; sha256: string; failureStage: string | null }> = [];
  const raw: Array<Record<string, unknown>> = [];
  async function measure(name: keyof typeof scenarios, implementation: Implementation) {
    const streams = await scenarios[name](implementation);
    const events = streams.reduce((sum, stream) => sum + stream.events, 0);
    collectGarbage();
    const dbBefore = await databaseStats();
    const before = { statements: sent.statements, control: sent.control, cpu: process.cpuUsage(), loop: performance.eventLoopUtilization(),
      bytes: allocated(), at: performance.now() };
    await Promise.all(streams.map(stream => stream.run.append(stream.events)));
    const endedAt = performance.now(), wallMs = endedAt - before.at, cpu = process.cpuUsage(before.cpu);
    const loop = performance.eventLoopUtilization(before.loop), bytes = allocated();
    const statements = sent.statements - before.statements, control = sent.control - before.control;
    const dbAfter = await databaseStats();
    const dbTimeMs = dbAfter.activeTimeMs - dbBefore.activeTimeMs;
    const [{ bytes: walBytes }] = await observer.execute<{ bytes: number }>(drizzleSql`
      select pg_wal_lsn_diff(${dbAfter.lsn}::pg_lsn, ${dbBefore.lsn}::pg_lsn)::float8 as bytes`);
    // Every measurement stops at endedAt, before the stored rows are read
    // back. Node.js reports a collection from a later immediate, so wait one
    // turn before draining; only collections that began in the window count.
    await new Promise(resolve => setImmediate(resolve));
    const gc = collectionsBetween(before.at, endedAt);
    for (const [runIndex, stream] of streams.entries()) {
      const rows = await db.select().from(heartbeatRunEvents)
        .where(eq(heartbeatRunEvents.runId, stream.run.runId)).orderBy(heartbeatRunEvents.seq);
      assert.deepEqual(rows.map(row => row.seq), Array.from({ length: HISTORY + stream.events }, (_, index) => index + 1),
        "Every event is stored once, in order, without a gap");
      if ("expected" in stream.run) {
        const content = rows.slice(HISTORY).map(({ eventType, stream, level, color, message, payload }) =>
          ({ eventType, stream, level, color, message, payload }));
        assert.deepEqual(content, stream.run.expected.map(event => ({ eventType: event.eventType, stream: event.stream ?? null,
          level: event.level ?? null, color: event.color ?? null, message: event.message ?? null, payload: event.payload ?? null })),
          "Every span name and payload is stored exactly once, in emission order");
        assert.deepEqual(stream.run.live.map(event => event.seq), rows.slice(HISTORY).map(row => row.seq),
          "One live publication per committed row, in seq order");
        assert(stream.run.live.every(event => event.transcriptBody === false));
        assert.deepEqual(stream.run.live.map(({ eventType, stream, level, color, message, payload }) =>
          ({ eventType, stream, level, color, message, payload })), content, "Live content equals committed sanitized content");
        const hash = createHash("sha256").update(JSON.stringify(content)).digest("hex");
        const previous = contentByRunIndex.get(runIndex);
        if (previous) assert.equal(hash, previous, "Before and after store byte-identical ordered span contents");
        else contentByRunIndex.set(runIndex, hash);
        const run: BaselineRun = { runId: stream.run.runId, adapter: "benchmark", environment: "local", phase: "cold",
          events: rows.slice(HISTORY).map(row => ({ ...row, createdAt: row.createdAt.toISOString() })) };
        const shifted: BaselineRun = { ...run, events: run.events.map(event => ({ ...event,
          createdAt: new Date(Date.parse(event.createdAt) + 1_000).toISOString() })) };
        assert.equal(spanTraceStartMs(run), SPAN_ORIGIN);
        assert.equal(traceStartMs(run), SPAN_ORIGIN);
        assert.equal(spanTraceStartMs(run), spanTraceStartMs(shifted));
        assert.equal(traceStartMs(run), traceStartMs(shifted));
        assert.deepEqual(runSpans(run), runSpans(shifted));
        assert.deepEqual(runTiming(run.events, SPAN_ORIGIN), runTiming(shifted.events, SPAN_ORIGIN));
        // This is a persisted-shape comparison, not a claim to exercise acpx's callback.
        assert.deepEqual(summarizeStartupReuse(content), summarizeStartupReuse(stream.run.inMemory));
        const facts = await readRunFailureStage(db, company!.id, stream.run.runId);
        assert.equal(facts?.failedStage, "runner.ingress.acquire");
        proofs.push({ scenario: name, runIndex, records: content.length, sha256: hash, failureStage: facts!.failedStage });
        await stream.run.finish();
      }
    }
    raw.push({ scenario: name, implementation: implementation.label, events, statements, control, wallMs, dbTimeMs,
      runRowUpdates: dbAfter.updates - dbBefore.updates, hotUpdates: dbAfter.hotUpdates - dbBefore.hotUpdates, walBytes });
    return { events, wallMs, dbTimeMs, statementsPer1000: statements * 1000 / events, statementsPerEvent: statements / events, transactionControlPerEvent: control / events,
      wallMsPerEvent: wallMs / events, cpuMsPerEvent: (cpu.user + cpu.system) / 1000 / events,
      mainThreadBusyMsPerEvent: loop.active / events,
      allocatedKbPerEvent: bytes === undefined || before.bytes === undefined ? null : (bytes - before.bytes) / 1024 / events,
      gcPausesPer1000Events: gc.count * 1000 / events, gcMsPer1000Events: gc.ms * 1000 / events };
  }

  const names = (process.env.SCENARIOS?.split(",") ?? Object.keys(scenarios)) as Array<keyof typeof scenarios>;
  assert(names.every(name => name in scenarios), "Unknown SCENARIOS entry");
  // The optional two-module baseline covers the original low-level scenarios,
  // not the full span gateway. Its unmodified whole-path control runs separately.
  const supportsScenario = (name: keyof typeof scenarios, implementation: Implementation) =>
    implementation.label === "current" || (name !== "span" && name !== "span-batch");
  // One discarded pass per implementation warms the JIT and the connection pool.
  for (const implementation of implementations) for (const name of names) {
    if (supportsScenario(name, implementation)) await measure(name, implementation);
  }
  const samples = new Map<string, Array<Awaited<ReturnType<typeof measure>>>>();
  for (let pass = 0; pass < PASSES; pass++) {
    // Alternate the order so machine load drifts over both implementations alike.
    for (const implementation of pass % 2 === 0 ? implementations : [...implementations].reverse()) {
      for (const name of pass % 2 === 0 ? names : [...names].reverse()) {
        if (!supportsScenario(name, implementation)) continue;
        const key = `${name}/${implementation.label}`;
        samples.set(key, [...samples.get(key) ?? [], await measure(name, implementation)]);
      }
    }
  }
  const median = (values: number[]) => [...values].sort((a, b) => a - b)[Math.floor(values.length / 2)]!;
  const round = (value: number) => Number(value.toFixed(3));
  const results = names.flatMap(name => implementations.filter(implementation => supportsScenario(name, implementation)).map(implementation => {
    const passes = samples.get(`${name}/${implementation.label}`)!;
    const field = (key: keyof (typeof passes)[number]) => passes.every(pass => pass[key] !== null)
      ? round(median(passes.map(pass => pass[key] as number))) : null;
    return { scenario: name, implementation: implementation.label, events: passes[0]!.events,
      statementsPer1000: field("statementsPer1000"), wallMs: field("wallMs"), dbTimeMs: field("dbTimeMs"),
      statementsPerEvent: field("statementsPerEvent"), transactionControlPerEvent: field("transactionControlPerEvent"),
      wallMsPerEvent: field("wallMsPerEvent"), cpuMsPerEvent: field("cpuMsPerEvent"),
      mainThreadBusyMsPerEvent: field("mainThreadBusyMsPerEvent"), allocatedKbPerEvent: field("allocatedKbPerEvent"),
      gcPausesPer1000Events: field("gcPausesPer1000Events"), gcMsPer1000Events: field("gcMsPer1000Events"),
      spread: Object.fromEntries((["statementsPer1000", "wallMs", "dbTimeMs"] as const).map(key => [key, {
        min: round(Math.min(...passes.map(pass => pass[key]))), max: round(Math.max(...passes.map(pass => pass[key]))),
      }])) };
  }));
  const [{ version }] = await db.execute(drizzleSql`select version() as version`) as unknown as [{ version: string }];
  console.log(JSON.stringify({ node: process.version, postgres: version.split(" ").slice(0, 2).join(" "),
    passes: PASSES, runs: RUNS, connections: CONNECTIONS, textBytes: TEXT_BYTES, history: HISTORY,
    spanProfile: process.env.SPAN_PROFILE ?? "representative-default",
    spanPath: "trace.end -> run-output -> lifecycle sanitization/settings -> SQL -> live publication",
    results, raw, proofs,
    proof: "Gapless unique seq; exact ordered stored/live contents match across arms; failure stage, reuse shape and both exact timing anchors pass" }, null, 2));
} finally {
  gcObserver.disconnect();
  clearInterval(keepAlive);
  await observer.$client.end();
  await db.$client.end();
  await temporary.cleanup();
}
