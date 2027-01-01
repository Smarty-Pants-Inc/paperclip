import { createHash } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { and, eq } from "drizzle-orm";
import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns } from "@paperclipai/db";
import { appendHeartbeatRunEvent, HeartbeatRunEventConflictError, type AppendHeartbeatRunEventInput } from "../heartbeat-run-events.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";

// Every native event row stores a digest of the Runner's event (source_payload_sha256). A redelivery, an acknowledged
// stop and the maintenance checks compare against it, so the digest of an event must never change. This is the
// original implementation, kept as the reference the stored digests are compared with.
function referenceCanonicalJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(referenceCanonicalJson).join(",")}]`;
  if (typeof value === "object" && value !== null) {
    const record = value as Record<string, unknown>;
    return `{${Object.keys(record)
      .filter((key) => record[key] !== undefined)
      .sort()
      .map((key) => `${JSON.stringify(key)}:${referenceCanonicalJson(record[key])}`)
      .join(",")}}`;
  }
  return JSON.stringify(value) ?? "null";
}
const referenceSha256 = (value: unknown) => createHash("sha256").update(referenceCanonicalJson(value), "utf8").digest("hex");

const support = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = support.supported ? describe : describe.skip;

const companyId = "31000000-0000-4000-8000-000000000001";
const agentId = "31000000-0000-4000-8000-000000000002";
const sourceInstanceId = "runner-digest";

function toolResultPayload() {
  return {
    kind: "tool_result", toolName: "get_task_context", status: "completed", durationMs: 1234.5, exitCode: 0,
    input: { issueId: "22222222-2222-4222-8222-222222222222", include: ["comments", "documents", "children"], limit: 50, cursor: null },
    output: { issue: { id: "x", title: "Résumé — café ☕ 日本語 😀", labels: [{ name: "b", color: "#fff" }, { name: "a", color: "#000" }] },
      comments: Array.from({ length: 6 }, (_, at) => ({ id: `c${at}`, body: `line ${at}\n\t"quoted" \\ back\u2028sep`, author: { id: `u${at}`, name: "N" }, edited: at % 2 === 0 })),
      stats: { total: 6, ratio: 0.1, big: 2 ** 53, tiny: 1e-7, huge: 1e21, negativeZero: -0 } },
    notes: undefined, meta: { z: 1, a: undefined, m: [undefined, null, 1, "two", { b: 2, a: 1 }] },
  };
}

// The payloads a Runner event can carry, and the edges of the digest's own writer. Lone UTF-16 surrogates are left out:
// PostgreSQL's jsonb refuses them, so an event that holds one is never stored and has no stored digest.
const SHAPES: Array<[string, unknown]> = [
  ["a tool result", toolResultPayload()],
  ["scalars", [null, true, false, 0, -0, 1.5, "", "a", "\u0000\u001f\"\\/"]],
  ["unicode keys and values", { "é": 1, "😀": 2, "a": 3, "B": 4, "\u2028": 5, "z\ud83d\ude00": "\ud83d\ude00 \u2029 tail" }],
  ["keys out of order, numeric-like keys", { "10": 1, "9": 2, "b": 3, "a": 4, "1": 5, "": 6, "A": 7 }],
  ["keys already in order", { "1": 1, "10": 2, "9": 3, a: 4, b: 5 }],
  ["undefined values", { a: undefined, b: { c: undefined, d: 1 }, e: [undefined, undefined] }],
  ["non-finite numbers", [Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY]],
  ["numbers", [0, -0, 1, -1, 0.1, 1e21, 1e-7, 123456789012345680000, 2 ** 53, Number.MIN_VALUE, Number.MAX_VALUE]],
  ["empty containers", { a: {}, b: [], c: [[]], d: [{}] }],
  ["functions and symbols", { f: () => 1, s: Symbol("x"), a: [() => 1, Symbol("y")] }],
  ["objects JSON would call toJSON on", { when: new Date(0), map: new Map([[1, 2]]), set: new Set([1]), re: /x/ }],
  ["a null prototype", Object.assign(Object.create(null), { b: 1, a: Object.assign(Object.create(null), { d: 1, c: 2 }) })],
  ["an own __proto__ key and a long key", JSON.parse(`{"__proto__":{"b":1,"a":2},"${"k".repeat(100)}":1,"constructor":2,"toString":3}`)],
  ["a sparse array", [1, , 3]],
  ["a typed array", { bytes: new Uint8Array([3, 2, 1]) }],
  ["40 levels deep", (() => { let value: unknown = { leaf: "x" }; for (let level = 0; level < 40; level += 1) value = { level, inner: value, other: [level] }; return value; })()],
  ["a very large string (crosses any internal chunk)", { text: "😀é".repeat(60_000), after: "tail" }],
  ["many small entries (crosses any internal chunk)", { rows: Array.from({ length: 5_000 }, (_, at) => ({ id: at, name: `row-${at}`, tags: ["a", "b"] })) }],
  ["null", null], ["undefined", undefined], ["a string", "é\u2028"], ["a number", 42],
];

describeEmbeddedPostgres("a native event's stored digest", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb>;
  let runOrdinal = 10;
  let runId = "";
  let sourceSeq = 0;

  // The event and the append input exactly as the control-plane port builds them (PaperclipControlPlanePort.appendEvent):
  // the stored payload is { prpEvent: event } and the digest is of the whole event.
  const runnerEvent = (payload: unknown, eventType = "item.completed") => {
    sourceSeq += 1;
    return {
      schemaVersion: 1, sourceKind: "runner", sourceInstanceId, sourceEventId: `event-${runId}-${sourceSeq}`, sourceSeq,
      runId, normalizedSessionId: "session-1", turnId: "turn-1", itemId: `item-${sourceSeq}`, eventType,
      occurredAt: "2026-12-17T06:22:36.123Z", payload,
    } as Record<string, unknown> & { sourceEventId: string; sourceSeq: number };
  };
  const appendInput = (event: Record<string, unknown> & { sourceEventId: string; sourceSeq: number }): AppendHeartbeatRunEventInput => ({
    companyId, runId, agentId, eventType: String(event.eventType), stream: "system", level: "info",
    payload: { prpEvent: event },
    nativeSource: { sourceInstanceId, sourceEventId: event.sourceEventId, sourceSeq: event.sourceSeq, protocolSchemaVersion: 1, canonicalPayload: event },
  });
  const storedDigest = async (sourceEventId: string) => (await db.select({ digest: heartbeatRunEvents.sourcePayloadSha256 })
    .from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.sourceEventId, sourceEventId))))
    .map(row => row.digest);
  const newRun = async () => {
    runId = `31000000-0000-4000-8000-${String(runOrdinal++).padStart(12, "0")}`;
    sourceSeq = 0;
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running" });
  };

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-native-digest-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Native digest", issuePrefix: "DIG" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Digest agent" });
  }, 60_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  it.each(SHAPES)("stores the reference digest of an event carrying %s, and takes its redelivery as a duplicate and a changed one as a conflict",
    async (_name, payload) => {
      await newRun();
      const event = runnerEvent(payload);
      const receipt = await appendHeartbeatRunEvent(db, appendInput(event));
      expect(receipt.disposition).toBe("committed");
      expect(await storedDigest(event.sourceEventId)).toEqual([referenceSha256(event)]);

      // The Runner resends the same event: the stored digest matches it, so it is the same event.
      expect((await appendHeartbeatRunEvent(db, appendInput(event))).disposition).toBe("duplicate");
      // The same source event with another payload is a conflict, never a second row.
      await expect(appendHeartbeatRunEvent(db, appendInput({ ...event, payload: { changed: true } })))
        .rejects.toBeInstanceOf(HeartbeatRunEventConflictError);
      expect(await storedDigest(event.sourceEventId)).toEqual([referenceSha256(event)]);
    }, 60_000);

  it("stores the digests recorded from the original implementation", async () => {
    await newRun();
    // canonicalPayload is the whole event; these three events were digested by the original code.
    const recorded: Array<[Record<string, unknown>, string]> = [
      [{ b: [1, { d: undefined, c: "é" }], a: null }, "f23940232beb7511a6b1447c4951712eacee4357a77b9fa926e50abe9fd424a1"],
      [{ code: "x" }, "f42e4b803d8d73ab5361154c7690b639e5513aca72a7d1df1c77d7e8440db109"],
    ];
    for (const [canonicalPayload, digest] of recorded) {
      sourceSeq += 1;
      const sourceEventId = `recorded-${sourceSeq}`;
      await appendHeartbeatRunEvent(db, {
        companyId, runId, agentId, eventType: "item.completed", stream: "system", level: "info", payload: { prpEvent: canonicalPayload },
        nativeSource: { sourceInstanceId, sourceEventId, sourceSeq, protocolSchemaVersion: 1, canonicalPayload },
      });
      expect(await storedDigest(sourceEventId)).toEqual([digest]);
    }
  });

  it("stores nothing for an event the digest cannot be taken of", async () => {
    await newRun();
    const bigint = runnerEvent({ a: 1n });
    await expect(appendHeartbeatRunEvent(db, appendInput(bigint))).rejects.toThrow();
    const cyclic: Record<string, unknown> = { a: 1 }; cyclic.self = cyclic;
    const cycle = runnerEvent(cyclic);
    await expect(appendHeartbeatRunEvent(db, appendInput(cycle))).rejects.toThrow();
    expect(await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId))).toEqual([]);
  });
});

// Work, not time: the arrays and joined strings the digest builds besides the hash input, counted at the Array methods
// canonical.ts calls, while the real append stores the event.
async function arrayWork<T>(run: () => Promise<T>): Promise<{ value: T; calls: Record<string, number> }> {
  const calls: Record<string, number> = { map: 0, filter: 0, sort: 0, join: 0 };
  const prototype = Array.prototype as unknown as Record<string, unknown>;
  const originals = Object.fromEntries(Object.keys(calls).map(name => [name, prototype[name]]));
  for (const name of Object.keys(calls)) {
    prototype[name] = function (this: unknown, ...args: unknown[]) {
      if ((new Error().stack ?? "").split("\n").slice(2, 4).some(line => /native-runtime\/canonical\.[jt]s:/.test(line))) calls[name] += 1;
      return (originals[name] as (...inner: unknown[]) => unknown).apply(this, args);
    };
  }
  try { return { value: await run(), calls }; }
  finally { for (const name of Object.keys(calls)) prototype[name] = originals[name]; }
}

describeEmbeddedPostgres("the work of a native event's digest", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb>;
  const runId = "31000000-0000-4000-8000-000000000099";
  let sourceSeq = 0;
  const append = (canonicalPayload: Record<string, unknown>) => {
    sourceSeq += 1;
    const sourceEventId = `work-${sourceSeq}`;
    return appendHeartbeatRunEvent(db, {
      companyId, runId, agentId, eventType: "item.completed", stream: "system", level: "info", payload: { prpEvent: canonicalPayload },
      nativeSource: { sourceInstanceId, sourceEventId, sourceSeq, protocolSchemaVersion: 1, canonicalPayload },
    }).then(async () => (await db.select({ digest: heartbeatRunEvents.sourcePayloadSha256 }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.sourceEventId, sourceEventId))))[0]!.digest);
  };

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-native-digest-work-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Native digest", issuePrefix: "DIG" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Digest agent" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running" });
  }, 60_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  it("builds no array and no joined string for a tool result whose keys are already in order", async () => {
    const ordered = (value: unknown): unknown => Array.isArray(value) ? value.map(ordered)
      : value && typeof value === "object" ? Object.fromEntries(Object.keys(value).filter(key => (value as Record<string, unknown>)[key] !== undefined).sort().map(key => [key, ordered((value as Record<string, unknown>)[key])]))
      : value;
    // The keys of a Runner event in the order its JSON arrives, here sorted, as serde writes a struct's fields.
    const event = ordered({ schemaVersion: 1, sourceKind: "runner", sourceInstanceId, sourceEventId: "work-1", sourceSeq: 1, runId,
      eventType: "item.completed", itemId: "item-1", payload: toolResultPayload() }) as Record<string, unknown>;
    const { value, calls } = await arrayWork(() => append(event));
    expect(value).toBe(referenceSha256(event));
    expect(calls).toEqual({ map: 0, filter: 0, sort: 0, join: 0 });
  });

  it("sorts only the objects whose keys are out of order, and filters only the one with an undefined value", async () => {
    // Two objects are out of order ({b,a} and {q,p}); each is sorted once. The other three are written as they are.
    const event = { b: 1, a: 2, inner: { x: 1, y: 2 }, list: [{ q: 1, p: 2 }, { p: 1, q: 2 }] };
    const { value, calls } = await arrayWork(() => append(event));
    expect(value).toBe(referenceSha256(event));
    expect(calls).toEqual({ map: 0, filter: 0, sort: 2, join: 0 });
    const withUndefined = { a: 1, b: undefined, c: 2 };
    const second = await arrayWork(() => append(withUndefined));
    expect(second.value).toBe(referenceSha256(withUndefined));
    expect(second.calls).toEqual({ map: 0, filter: 1, sort: 1, join: 0 });
  });
});
