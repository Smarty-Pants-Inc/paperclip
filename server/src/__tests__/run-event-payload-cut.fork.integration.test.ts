import { createHash, randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { and, asc, eq, sql } from "drizzle-orm";
import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns } from "@paperclipai/db";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import { createHeartbeatRunOutput } from "../services/heartbeat/run-output.js";
import { createObjectRunLogStore } from "../services/object-run-log-store.js";
import { objectLogProvider } from "../services/heartbeat/__tests__/object-log-fixture.js";
import { formatNativeRunLogEvent } from "../services/native-runtime/native-run-log-export.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = support.supported ? describe : describe.skip;

const SOURCE = "run-event-payload-measure";
const SESSION = "session-payload-measure";
const TURN = "turn-payload-measure";

describeEmbeddedPostgres("run event payload cut", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb>;
  let writer: ReturnType<typeof createDb>;
  const companyId = randomUUID();
  const agentId = randomUUID();
  const runId = randomUUID();
  const warmRunId = randomUUID();
  const objectRunId = randomUUID();

  const event = (seq: number, eventType: string, payload: Record<string, unknown>, extra: Record<string, unknown> = {}) => ({
    schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceKind: "runner", sourceInstanceId: SOURCE,
    sourceEventId: `${SOURCE}:${seq}`, sourceSeq: seq, runId, normalizedSessionId: SESSION,
    eventType, priority: 1, emittedAt: new Date(Date.UTC(2026, 11, 21, 8, 0, 0, seq)).toISOString(), payload, ...extra,
  });
  const append = async (eventValue: Record<string, unknown>, targetRunId = runId) => {
    const ev = { ...eventValue, runId: targetRunId };
    return appendHeartbeatRunEvent(writer, {
      companyId, agentId, runId: targetRunId, eventType: ev.eventType as string, stream: "system", level: "info",
      payload: { prpEvent: ev },
      nativeSource: { sourceInstanceId: SOURCE, sourceEventId: ev.sourceEventId as string, sourceSeq: ev.sourceSeq as number,
        protocolSchemaVersion: 1, canonicalPayload: ev },
    });
  };
  const lsn = async () => {
    const [row] = await writer.execute<{ lsn: string }>(sql`select pg_current_wal_insert_lsn()::text as lsn`);
    return row!.lsn;
  };
  const walDelta = async (before: string) => {
    const [row] = await writer.execute<{ bytes: string }>(sql`select pg_wal_lsn_diff(pg_current_wal_insert_lsn(), ${before}::pg_lsn)::text as bytes`);
    return Number(row!.bytes);
  };

  beforeAll(async () => {
    process.env.PAPERCLIP_RUN_EVENT_COALESCE_MS = "200";
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-run-event-payload-cut-", { localOnly: true });
    db = createDb(temporary.connectionString);
    writer = createDb(temporary.connectionString, { maxConnections: 1, prepare: true });
    await db.insert(companies).values({ id: companyId, name: "Run event payload measurement", issuePrefix: "RPE" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Measured agent" });
    for (const id of [runId, warmRunId, objectRunId]) {
      await db.insert(heartbeatRuns).values({ id, companyId, agentId, status: "running", runtimeMode: "native", startedAt: new Date(),
        contextSnapshot: { issueId: null, note: "warmup" } });
    }
    // Warm the relation, WAL and planner before measuring.
    for (let i = 1; i <= 5; i++) await append(event(i, "item.delta", { kind: "agentMessage", channel: "progress", text: "warm" }), warmRunId);
  }, 120_000);

  afterAll(async () => {
    await writer?.$client.end({ timeout: 1 });
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  it("cuts tool-progress text from event rows while rows and ordering stay", async () => {
    const events: Array<{ ev: Record<string, unknown>; group: string }> = [];
    let seq = 1;
    const push = (eventType: string, payload: Record<string, unknown>, extra: Record<string, unknown> = {}) =>
      events.push({ ev: event(seq++, eventType, payload, extra), group: eventType });
    push("session.started", { provider: "codex", model: "gpt-5" });
    push("turn.submitted", { prompt: "Run the test suite and report." });
    push("turn.accepted", {});
    push("turn.started", {});
    push("item.started", { kind: "reasoning", channel: "progress", text: "" }, { itemId: "reasoning-1" });
    // Coalescing (switch 200 ms) joins these 600 small fragments into 5 rows of ~8 KiB.
    const fragment = "Checking the tool output and summarizing the result. ";
    for (let i = 0; i < 5; i++) {
      const text = fragment.repeat(Math.floor(8192 / fragment.length));
      push("item.delta", { kind: "reasoning", channel: "progress", text }, { itemId: "reasoning-1" });
    }
    push("item.completed", { kind: "reasoning", channel: "progress", text: "Reasoning complete." }, { itemId: "reasoning-1" });
    push("item.started", { kind: "agentMessage", channel: "progress", text: "" }, { itemId: "answer-1" });
    for (let i = 0; i < 4; i++) {
      const text = "I will run the test suite, inspect failures, and report the result clearly. ".repeat(110);
      push("item.delta", { kind: "agentMessage", channel: "progress", text }, { itemId: "answer-1" });
    }
    push("item.completed", { kind: "agentMessage", channel: "final", text: "The suite passed after the fix." }, { itemId: "answer-1" });
    const execBase = { schema: "paperclip.tool.execution.v1", executionId: "exec-1", transport: "process", operation: "execute",
      name: "pnpm test", target: null, namespace: null, readOnly: false, exitCode: null, durationMs: null,
      outputBytes: 0, outputTruncated: false, outputDigest: "sha256:" + "0".repeat(64) };
    const outputLine = (i: number) =>
      `PASS src/suite-${(i % 97).toString().padStart(2, "0")}.test.ts > case ${i} :: ${createHash("sha256").update(`case-${i}`).digest("hex").slice(0, 24)}\n`;
    const digest = (value: string) => `sha256:${createHash("sha256").update(value).digest("hex")}`;
    const fullOutput = Array.from({ length: 2000 }, (_, i) => outputLine(i)).join("").slice(0, 65536);
    push("tool.execution.started", { ...execBase, status: "running", progress: null, output: "" });
    // A 64 KiB tool output streamed in 128 chunks of 512 bytes, as Codex outputDelta does.
    for (let i = 0; i < 128; i++) {
      const chunkText = fullOutput.slice(i * 512, i * 512 + 512);
      push("tool.execution.progressed", { ...execBase, status: "running", progress: chunkText.slice(0, 4000),
        output: chunkText, outputBytes: chunkText.length, outputDigest: digest(chunkText) });
    }
    push("tool.execution.completed", { ...execBase, status: "completed", progress: null, output: fullOutput,
      outputBytes: fullOutput.length, outputTruncated: false, outputDigest: digest(fullOutput), exitCode: 0, durationMs: 1234 });
    push("usage.reported", { provider: "codex", model: "gpt-5", usage: { inputTokens: 1000, outputTokens: 200 } });
    push("turn.completed", { status: "completed", error: null });
    push("run.terminal", { schema: "paperclip.prp.terminal.v1", turnTerminalState: "completed", runTerminalState: "succeeded",
      reportedWorkDisposition: "done", summary: "Done." });

    const samples: Array<{ eventType: string; rows: number; payloadBytes: number; walBytes: number }> = [];
    for (const { ev, group } of events) {
      const before = await lsn();
      await append(ev);
      const wal = await walDelta(before);
      const last = samples.at(-1);
      if (last && last.eventType === group) { last.rows += 1; last.walBytes += wal; }
      else samples.push({ eventType: group, rows: 1, payloadBytes: 0, walBytes: wal });
    }
    const grouped = await db.execute<{ event_type: string; rows: string; payload_bytes: string; row_bytes: string }>(sql`
      select event_type, count(*)::text as rows,
        coalesce(sum(pg_column_size(payload)), 0)::text as payload_bytes,
        coalesce(sum(pg_column_size(e)), 0)::text as row_bytes
      from heartbeat_run_events e where run_id = ${runId}::uuid
      group by event_type order by sum(pg_column_size(payload)) desc`);
    const rows = (Array.isArray(grouped) ? grouped : (grouped as { rows?: unknown[] }).rows ?? []) as Array<Record<string, string>>;
    const table = rows.map(r => ({
      eventType: r.event_type,
      rows: Number(r.rows),
      payloadBytes: Number(r.payload_bytes),
      rowBytes: Number(r.row_bytes),
      walBytes: samples.find(s => s.eventType === r.event_type)?.walBytes ?? 0,
    }));
    const total = table.reduce((acc, r) => ({ rows: acc.rows + r.rows, payloadBytes: acc.payloadBytes + r.payloadBytes,
      rowBytes: acc.rowBytes + r.rowBytes, walBytes: acc.walBytes + r.walBytes }), { rows: 0, payloadBytes: 0, rowBytes: 0, walBytes: 0 });
    expect(table.length).toBeGreaterThan(3);
    const progressed = table.find(r => r.eventType === "tool.execution.progressed")!;
    expect(progressed.rows).toBe(128);
    const storedRows = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId)).orderBy(asc(heartbeatRunEvents.seq));
    for (const row of storedRows.filter(r => r.eventType === "tool.execution.progressed")) {
      const payload = (row.payload as { prpEvent: { payload: Record<string, unknown> } }).prpEvent.payload;
      expect(payload.output).toBe("");
      expect(payload.progress).toBeNull();
      expect(payload.executionId).toBe("exec-1");
      expect(payload.status).toBe("running");
      expect(payload.outputDigest).toBeNull();
      expect(Number(payload.outputBytes)).toBeGreaterThan(0);
    }
  });

  it("keeps every removed tool-progress byte in the run's object log and leaves pointer rows intact", async () => {
    const fullEvents: Record<string, unknown>[] = [];
    const varied: (seq: number, eventType: string, payload: Record<string, unknown>, extra?: Record<string, unknown>) => Record<string, unknown> =
      (seq, eventType, payload, extra = {}) => ({
        ...event(seq, eventType, payload, extra), runId: objectRunId,
      });
    const base = { schema: "paperclip.tool.execution.v1", executionId: "log-exec", transport: "process", operation: "execute",
      name: "node --test", target: null, namespace: null, readOnly: false, status: "running", durationMs: null,
      exitCode: null, progress: null, output: "", outputBytes: 0, outputTruncated: false, outputDigest: "sha256:" + "0".repeat(64) };
    const digest = (value: string) => `sha256:${createHash("sha256").update(value).digest("hex")}`;
    fullEvents.push(varied(1, "tool.execution.started", { ...base }));
    let originalProgressBytes = 0;
    for (let i = 0; i < 8; i++) {
      const text = `tool progress line ${i} ${createHash("sha256").update(`log-${i}`).digest("hex")}\n`;
      originalProgressBytes += Buffer.byteLength(text) * 2;
      fullEvents.push(varied(i + 2, "tool.execution.progressed", { ...base, progress: text,
        output: text, outputBytes: Buffer.byteLength(text), outputDigest: digest(text) }));
    }
    fullEvents.push(varied(10, "tool.execution.completed", { ...base, status: "completed", exitCode: 0,
      output: "done\n", outputBytes: 5, outputDigest: digest("done\n") }));

    const provider = objectLogProvider();
    const store = createObjectRunLogStore({ provider, keyPrefix: "main/run-logs", assertWriterAuthority: async () => undefined });
    const [runRow] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, objectRunId));
    const output = createHeartbeatRunOutput(db, {
      run: runRow!, runId: objectRunId, issueId: null, runLogStore: store,
      identityRedactor: { chunk: (_stream, chunk) => chunk, redact: value => value } as never,
      secretKeys: new Set(), appendRunEvent: async () => undefined as never,
      getCurrentUserRedactionOptions: async () => ({ enabled: false }),
    });
    const handlers = await output.begin(runRow!);
    expect(handlers.onPersistedNativeLog).toBeDefined();
    for (const fullEvent of fullEvents) {
      const receipt = await appendHeartbeatRunEvent(writer, {
        companyId, agentId, runId: objectRunId, eventType: fullEvent.eventType as string, stream: "system", level: "info",
        payload: { prpEvent: fullEvent },
        nativeSource: { sourceInstanceId: SOURCE, sourceEventId: fullEvent.sourceEventId as string,
          sourceSeq: fullEvent.sourceSeq as number, protocolSchemaVersion: 1, canonicalPayload: fullEvent },
      });
      await handlers.onPersistedNativeLog!(receipt.row.seq, formatNativeRunLogEvent(fullEvent as never));
    }
    await store.finalize(output.handle!);
    const reader = createObjectRunLogStore({ provider, keyPrefix: "main/run-logs", assertWriterAuthority: async () => undefined });
    const { content } = await reader.read({ store: "s3_segments", logRef: output.handle!.logRef }, { limitBytes: 4 * 1024 * 1024 });
    const logged = content.trimEnd().split("\n").map(line => JSON.parse(JSON.parse(line).chunk).event as Record<string, unknown>);
    expect(logged).toEqual(fullEvents);
    const loggedProgress = logged.filter(e => e.eventType === "tool.execution.progressed");
    const loggedBytes = loggedProgress.reduce((sum, e) => {
      const p = e.payload as Record<string, unknown>;
      return sum + Buffer.byteLength(String(p.output ?? "")) + Buffer.byteLength(String(p.progress ?? ""));
    }, 0);
    expect(loggedBytes).toBe(originalProgressBytes);
    const rows = await db.select().from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.runId, objectRunId), eq(heartbeatRunEvents.eventType, "tool.execution.progressed")))
      .orderBy(asc(heartbeatRunEvents.seq));
    expect(rows).toHaveLength(8);
    const rowBytes = rows.reduce((sum, row) => {
      const p = (row.payload as { prpEvent: { payload: Record<string, unknown> } }).prpEvent.payload;
      expect(p.output).toBe("");
      expect(p.progress).toBeNull();
      expect(p.outputDigest).toBeNull();
      return sum + Buffer.byteLength(String(p.output ?? "")) + Buffer.byteLength(String(p.progress ?? ""));
    }, 0);
    expect(rowBytes).toBe(0);
    const allRows = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, objectRunId));
    expect(allRows).toHaveLength(fullEvents.length);
  });
});
