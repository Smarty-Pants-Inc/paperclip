import { createHash } from "node:crypto";
import { Readable } from "node:stream";
import { afterEach, describe, expect, it, vi } from "vitest";
import { loadConfig } from "../config.js";
import type { StorageProvider } from "../storage/types.js";
import { createObjectRunLogStore } from "../services/object-run-log-store.js";
import type { RunLogHandle, RunLogPublishedSpanBatch } from "../services/run-log-store.js";
import { publishRunSpanBatches } from "../services/heartbeat/run-span-index.js";

const FLUSH_MS_ENV = "PAPERCLIP_RUN_LOG_FLUSH_MS";
const RUN = { companyId: "company", agentId: "agent", runId: "run" };
const BASE_MS = Date.parse("2026-10-30T00:00:00.000Z");

afterEach(() => {
  vi.useRealTimers();
  vi.unstubAllEnvs();
});

async function readBody(body: AsyncIterable<Uint8Array>) {
  const chunks: Buffer[] = [];
  for await (const bytes of body) chunks.push(Buffer.from(bytes));
  return Buffer.concat(chunks);
}

function createFakeObjectStore() {
  const objects = new Map<string, Buffer>();
  const stats = {
    segmentPuts: 0,
    indexNodePuts: 0,
    headPuts: 0,
    probePuts: 0,
    unconditionalPuts: 0,
  };
  const etag = (bytes: Buffer) => createHash("sha256").update(bytes).digest("hex");
  const provider: StorageProvider = {
    id: "s3",
    async putObject() {
      stats.unconditionalPuts++;
      throw new Error("unexpected unconditional PUT");
    },
    async putObjectConditional(input) {
      const old = objects.get(input.objectKey);
      if (input.ifNoneMatch ? old : !old || etag(old) !== input.ifMatch)
        throw Object.assign(new Error("conflict"), { name: "PreconditionFailed" });
      const bytes = Buffer.isBuffer(input.body)
        ? Buffer.from(input.body)
        : await readBody(input.body);
      objects.set(input.objectKey, bytes);
      if (input.objectKey.endsWith("/head.json")) stats.headPuts++;
      else if (input.objectKey.includes("/objects/")) {
        // Payload segments are NDJSON records; index nodes are JSON objects.
        if (bytes.toString("utf8").startsWith('{"level":')) stats.indexNodePuts++;
        else stats.segmentPuts++;
      } else stats.probePuts++;
      return { etag: etag(bytes) };
    },
    async getObject(input) {
      const bytes = objects.get(input.objectKey);
      if (!bytes) throw Object.assign(new Error("missing"), { name: "NoSuchKey" });
      return {
        stream: Readable.from([bytes]),
        etag: etag(bytes),
        contentLength: bytes.length,
      };
    },
    async headObject(input) {
      return { exists: objects.has(input.objectKey) };
    },
    async deleteObject(input) {
      objects.delete(input.objectKey);
    },
    async listObjects(input) {
      return { keys: [...objects.keys()].filter((key) => key.startsWith(input.prefix)) };
    },
  };
  return { provider, objects, stats };
}

function journalShape(
  objects: Map<string, Buffer>,
  logRef: string,
  prefix: string,
) {
  const base = `${prefix}/segments-v1/${logRef}`;
  const headKey = `${base}/head.json`;
  const headBytes = objects.get(headKey);
  if (!headBytes) throw new Error(`missing head ${headKey}`);
  const head = JSON.parse(headBytes.toString("utf8")) as Record<string, unknown>;
  const keys = [...objects.keys()].filter((key) => key.startsWith(`${base}/`)).sort();
  const keyPattern = new RegExp(`^${base}/objects/[0-9a-f]{64}$`);
  const recordKeySignatures = new Set<string>();
  const indexNodeKeySignatures = new Set<string>();
  let allKeysMatchPattern = true;
  for (const key of keys) {
    if (key === headKey) continue;
    if (!keyPattern.test(key)) allKeysMatchPattern = false;
    const bytes = objects.get(key)!;
    const digest = createHash("sha256").update(bytes).digest("hex");
    expect(key).toBe(`${base}/objects/${digest}`);
    const text = bytes.toString("utf8");
    if (text.startsWith('{"level":')) {
      const parsed = JSON.parse(text) as Record<string, unknown>;
      indexNodeKeySignatures.add(Object.keys(parsed).sort().join(","));
    } else {
      for (const line of text.trimEnd().split("\n")) {
        const record = JSON.parse(line) as Record<string, unknown>;
        recordKeySignatures.add(Object.keys(record).sort().join(","));
      }
    }
  }
  return {
    base,
    headKey,
    head,
    headKeySignature: Object.keys(head).sort().join(","),
    recordKeySignatures: [...recordKeySignatures].sort(),
    indexNodeKeySignatures: [...indexNodeKeySignatures].sort(),
    allKeysMatchPattern,
    keys,
  };
}

async function simulateSixtySeconds(flushMs: number) {
  vi.useRealTimers();
  vi.useFakeTimers();
  vi.setSystemTime(BASE_MS);
  const fake = createFakeObjectStore();
  const spanUpdates: number[][] = [];
  // heartbeat/run-output.ts wires onSpanBatchesPublished to publishRunSpanBatches,
  // whose single SQL statement updates heartbeat_runs.log_span_index. A fake Db
  // records one update per call while the real callback and validation run.
  const fakeRunSpanDb = {
    execute: async () => {
      return [{ first_seq: String(spanUpdates.length + 1) }];
    },
  } as unknown as Parameters<typeof publishRunSpanBatches>[0];
  const store = createObjectRunLogStore({
    provider: fake.provider,
    keyPrefix: "run-logs",
    flushMs,
    assertWriterAuthority: async () => undefined,
  });
  let handle!: RunLogHandle;
  handle = await store.begin({
    ...RUN,
    onSpanBatchesPublished: async (batches: readonly RunLogPublishedSpanBatch[]) => {
      await publishRunSpanBatches(
        fakeRunSpanDb,
        { id: RUN.runId, companyId: RUN.companyId, agentId: RUN.agentId },
        handle,
        batches,
      );
      spanUpdates.push(batches.map((batch) => batch.spanEvents.length));
    },
  });
  const committed: Promise<number>[] = [];
  let lineSeq = 0;

  // 300 ticks of 200 ms reach t = 60 s. One stdout line is written per tick;
  // one native span batch is written every second so each publishable batch
  // carries a run-span-index update as well as a payload segment.
  for (let tick = 1; tick <= 300; tick++) {
    await vi.advanceTimersByTimeAsync(200);
    const ts = new Date(BASE_MS + tick * 200).toISOString();
    lineSeq++;
    const line = await store.enqueue!(handle, {
      stream: "stdout",
      chunk: `line ${lineSeq}\n`,
      ts,
      seq: lineSeq,
    });
    committed.push(line.committed);
    if (tick % 5 === 0) {
      const span = await store.enqueue!(handle, {
        stream: "system",
        chunk: "",
        ts,
        spanEvents: [{ message: `span ${tick}`, payload: { tick } }],
      });
      committed.push(span.committed);
    }
  }
  // Settle the last timer's span publication without advancing the clock.
  await vi.advanceTimersByTimeAsync(0);

  const headKey = `run-logs/segments-v1/${handle.logRef}/head.json`;
  const beforeFinish = {
    segmentPuts: fake.stats.segmentPuts,
    spanUpdates: spanUpdates.length,
    headEnd: (JSON.parse(fake.objects.get(headKey)!.toString("utf8")) as { end: number }).end,
  };
  const summary = await store.finalize(handle);
  const sizes = await Promise.all(committed);
  const expectedBytes = sizes.reduce((sum, size) => sum + size, 0);
  const content = (await store.read(handle)).content;
  const records = content
    .trimEnd()
    .split("\n")
    .map((line) => JSON.parse(line) as Record<string, unknown>);
  const payloadLines = records
    .filter((record) => record.stream === "stdout")
    .map((record) => record.chunk)
    .join("");
  const spanEvents = records
    .filter((record) => Array.isArray(record.spanEvents))
    .flatMap((record) => record.spanEvents as unknown[]);
  const shape = journalShape(fake.objects, handle.logRef, "run-logs");

  return {
    flushMs,
    stats: fake.stats,
    spanUpdates,
    spanUpdateCount: spanUpdates.length,
    totalSpanEvents: spanUpdates.flat().reduce((sum, count) => sum + count, 0),
    publishedSpanEvents: spanEvents.length,
    beforeFinish,
    summary,
    expectedBytes,
    contentBytes: Buffer.byteLength(content, "utf8"),
    payloadLines,
    shape,
  };
}

describe("object run-log flush interval", () => {
  it("writes one line every 200 ms for 60 s and batches PUTs and span-index updates at 1 s vs 10 s without losing bytes", async () => {
    const oneSecond = await simulateSixtySeconds(1000);
    const tenSeconds = await simulateSixtySeconds(10000);

    // One payload segment PUT is written per published batch; the journal's
    // head and index-node PUTs follow the same batch count, and publishSpanBatches
    // invokes publishRunSpanBatches once per batch carrying span records.
    expect(oneSecond.stats.segmentPuts).toBeGreaterThanOrEqual(59);
    expect(oneSecond.stats.segmentPuts).toBeLessThanOrEqual(61);
    expect(oneSecond.spanUpdateCount).toBeGreaterThanOrEqual(59);
    expect(oneSecond.spanUpdateCount).toBeLessThanOrEqual(61);
    expect(tenSeconds.stats.segmentPuts).toBeLessThanOrEqual(7);
    expect(tenSeconds.spanUpdateCount).toBeLessThanOrEqual(7);
    expect(tenSeconds.stats.segmentPuts).toBeLessThan(oneSecond.stats.segmentPuts);
    expect(tenSeconds.spanUpdateCount).toBeLessThan(oneSecond.spanUpdateCount);
    expect(oneSecond.stats.unconditionalPuts).toBe(0);
    expect(tenSeconds.stats.unconditionalPuts).toBe(0);

    for (const run of [oneSecond, tenSeconds]) {
      const expectedLines = Array.from({ length: 300 }, (_, index) => `line ${index + 1}\n`).join("");
      expect(run.payloadLines).toBe(expectedLines);
      expect(run.publishedSpanEvents).toBe(60);
      expect(run.totalSpanEvents).toBe(60);
      expect(run.summary.bytes).toBe(run.expectedBytes);
      expect(run.contentBytes).toBe(run.expectedBytes);
      expect(run.summary.sha256).not.toBeNull();

      // The last 200 ms batch is still pending before finish and is published
      // by finalize, which also closes the head.
      expect(run.beforeFinish.segmentPuts).toBeLessThan(run.stats.segmentPuts);
      expect(run.stats.segmentPuts).toBe(run.beforeFinish.segmentPuts + 1);
      expect(run.beforeFinish.spanUpdates).toBeLessThan(run.spanUpdateCount);
      expect(run.beforeFinish.headEnd).toBeLessThan(run.expectedBytes);
      expect(run.shape.head.end).toBe(run.expectedBytes);
      expect(run.shape.head.closed).toBe(true);
      expect(run.shape.head.v).toBe(1);
      expect(run.shape.head.generation).toBe(1);
      expect(run.shape.head.deleted).toBe(false);
      expect(run.shape.allKeysMatchPattern).toBe(true);
      expect(run.shape.recordKeySignatures).toEqual([
        "attemptId,chunk,seq,stream,ts",
        "attemptId,chunk,spanEvents,stream,ts",
      ]);
      expect(run.shape.indexNodeKeySignatures).toEqual(["children,level"]);
    }

    // The key namespace and record/head formats match; segment hashes differ
    // only because the batch boundaries and content-addressed keys differ.
    expect(tenSeconds.shape.base).toBe(oneSecond.shape.base);
    expect(tenSeconds.shape.headKey).toBe(oneSecond.shape.headKey);
    expect(tenSeconds.shape.headKeySignature).toBe(oneSecond.shape.headKeySignature);
    expect(tenSeconds.shape.recordKeySignatures).toEqual(oneSecond.shape.recordKeySignatures);
    expect(tenSeconds.shape.indexNodeKeySignatures).toEqual(oneSecond.shape.indexNodeKeySignatures);
    expect(tenSeconds.shape.head.end).toBe(oneSecond.shape.head.end);
    expect(tenSeconds.shape.head.sequence).toBe(oneSecond.shape.head.sequence);
    expect(tenSeconds.shape.head.sourceCursor).toBe(oneSecond.shape.head.sourceCursor);
    expect(tenSeconds.shape.head.v).toBe(oneSecond.shape.head.v);
    expect(tenSeconds.shape.head.closed).toBe(oneSecond.shape.head.closed);
  });

  it("keeps the segment-size trigger immediate and independent of the flush interval", async () => {
    vi.useFakeTimers();
    vi.setSystemTime(BASE_MS);
    const fake = createFakeObjectStore();
    const spanUpdates: number[] = [];
    const store = createObjectRunLogStore({
      provider: fake.provider,
      keyPrefix: "run-logs",
      flushMs: 10_000,
      segmentBytes: 1024,
      assertWriterAuthority: async () => undefined,
    });
    const handle = await store.begin({
      ...RUN,
      onSpanBatchesPublished: async () => {
        spanUpdates.push(1);
      },
    });
    const { committed } = await store.enqueue!(handle, {
      stream: "stdout",
      chunk: "x".repeat(2048),
      ts: new Date(BASE_MS).toISOString(),
      seq: 1,
    });
    const bytes = await committed;
    expect(bytes).toBeGreaterThan(1024);
    expect(fake.stats.segmentPuts).toBe(1);
    expect(spanUpdates).toHaveLength(0);
    const summary = await store.finalize(handle);
    expect(summary.bytes).toBe(bytes);
    expect((await store.read(handle)).content).toContain("x".repeat(2048));
  });
});

describe("PAPERCLIP_RUN_LOG_FLUSH_MS env wiring", () => {
  it("keeps the default at 1000 ms and accepts 1000 through 10000 ms", () => {
    vi.stubEnv(FLUSH_MS_ENV, "");
    expect(loadConfig(null).runLogFlushMs).toBe(1000);

    for (const value of ["1000", " 10000 "]) {
      vi.stubEnv(FLUSH_MS_ENV, value);
      expect(loadConfig(null).runLogFlushMs).toBe(Number(value.trim()));
    }
  });

  it.each(["999", "10001", "1000.5", "not-a-number", "-1000"])(
    "refuses %s at startup and names the variable",
    (value) => {
      vi.stubEnv(FLUSH_MS_ENV, value);
      expect(() => loadConfig(null)).toThrow(FLUSH_MS_ENV);
    },
  );
});
