import { createHash } from "node:crypto";
import { describe, expect, it } from "vitest";
import { canonicalNativeJson, nativeSha256 } from "./canonical.js";

// The digest is stored on every native event row and compared on redelivery, so it must never change: this is the original
// implementation, kept as the reference the real one is compared with.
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

function toolResultEvent(index: number) {
  return {
    schemaVersion: 1, sourceKind: "runner", sourceInstanceId: "runner-1", sourceEventId: `event-${index}`, sourceSeq: index,
    runId: "11111111-1111-4111-8111-111111111111", normalizedSessionId: "session-1", turnId: "turn-1", itemId: `item-${index}`,
    eventType: "item.completed", occurredAt: "2026-12-17T06:22:36.123Z",
    payload: {
      kind: "tool_result", toolName: "get_task_context", status: "completed", durationMs: 1234.5, exitCode: 0,
      input: { issueId: "22222222-2222-4222-8222-222222222222", include: ["comments", "documents", "children"], limit: 50, cursor: null },
      output: { issue: { id: "x", title: "Résumé — café ☕ 日本語 😀", labels: [{ name: "b", color: "#fff" }, { name: "a", color: "#000" }] },
        comments: Array.from({ length: 6 }, (_, at) => ({ id: `c${at}`, body: `line ${at}\n\t"quoted" \\ back\u2028sep`, author: { id: `u${at}`, name: "N" }, edited: at % 2 === 0 })),
        stats: { total: 6, ratio: 0.1, big: 2 ** 53, tiny: 1e-7, huge: 1e21, negativeZero: -0 } },
      notes: undefined, meta: { z: 1, a: undefined, m: [undefined, null, 1, "two", { b: 2, a: 1 }] },
    },
  };
}

const CORPUS: Array<[string, unknown]> = [
  ["tool result", toolResultEvent(1)],
  ["tool result, later", toolResultEvent(99)],
  ["scalars", [null, true, false, 0, -0, 1.5, "", "a", "\u0000\u001f\"\\/"]],
  ["top-level scalars as arrays of one", [1]],
  ["unicode keys and values", { "é": 1, "😀": 2, "a": 3, "B": 4, "\u2028": 5, "z\ud83d\ude00": "\ud83d\ude00 \ud800 lone \udc00" }],
  ["keys out of order, numeric-like keys", { "10": 1, "9": 2, "b": 3, "a": 4, "1": 5, "": 6, "A": 7 }],
  ["keys already in order", { "1": 1, "10": 2, "9": 3, a: 4, b: 5 }],
  ["undefined values", { a: undefined, b: { c: undefined, d: 1 }, e: [undefined, undefined] }],
  ["non-finite numbers", [Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY]],
  ["numbers", [0, -0, 1, -1, 0.1, 1e21, 1e-7, 123456789012345680000, 2 ** 53, Number.MIN_VALUE, Number.MAX_VALUE]],
  ["empty containers", { a: {}, b: [], c: [[]], d: [{}] }],
  ["functions and symbols", { f: () => 1, s: Symbol("x"), a: [() => 1, Symbol("y")] }],
  ["objects JSON would call toJSON on", { when: new Date(0), map: new Map([[1, 2]]), set: new Set([1]), re: /x/ }],
  ["null prototype", Object.assign(Object.create(null), { b: 1, a: Object.assign(Object.create(null), { d: 1, c: 2 }) })],
  ["own __proto__ key, long key, repeated keys across calls", JSON.parse(`{"__proto__":{"b":1,"a":2},"${"k".repeat(100)}":1,"constructor":2,"toString":3}`)],
  ["sparse array", [1, , 3]],
  ["typed array", { bytes: new Uint8Array([3, 2, 1]) }],
  ["deep", (() => { let value: unknown = { leaf: "x" }; for (let level = 0; level < 40; level += 1) value = { level, inner: value, other: [level] }; return value; })()],
  ["very large string (crosses any internal chunk)", { text: "😀é".repeat(60_000), after: "tail" }],
  ["many small entries (crosses any internal chunk)", { rows: Array.from({ length: 5_000 }, (_, at) => ({ id: at, name: `row-${at}`, tags: ["a", "b"] })) }],
  ["scalars at top level: null", null], ["scalars at top level: undefined", undefined], ["scalars at top level: string", "é\u2028"], ["scalars at top level: number", 42],
];

describe("native canonical JSON digest", () => {
  it.each(CORPUS)("is byte-identical to the stored form for %s", (_name, value) => {
    expect(canonicalNativeJson(value)).toBe(referenceCanonicalJson(value));
    expect(nativeSha256(value)).toBe(referenceSha256(value));
  });
  it("matches digests recorded from the original implementation", () => {
    expect(nativeSha256({ b: [1, { d: undefined, c: "é" }], a: null })).toBe("f23940232beb7511a6b1447c4951712eacee4357a77b9fa926e50abe9fd424a1");
    expect(nativeSha256([])).toBe("4f53cda18c2baa0c0354bb5f9a3ecbe5ed12ab4d8e11ba873c2f11161202b945");
    expect(nativeSha256({ code: "x" })).toBe("f42e4b803d8d73ab5361154c7690b639e5513aca72a7d1df1c77d7e8440db109");
  });
  it("throws what the original threw for a BigInt, and on a cycle", () => {
    expect(() => nativeSha256({ a: 1n })).toThrow(TypeError);
    const cyclic: Record<string, unknown> = { a: 1 }; cyclic.self = cyclic;
    expect(() => nativeSha256(cyclic)).toThrow(RangeError);
  });
});

// Work, not time: the arrays and strings the digest builds besides the hash input. Counted by the Array methods canonical.ts calls.
function arrayWork<T>(run: () => T): { value: T; calls: Record<string, number> } {
  const calls: Record<string, number> = { map: 0, filter: 0, sort: 0, join: 0 };
  const originals = Object.fromEntries(Object.keys(calls).map(name => [name, (Array.prototype as unknown as Record<string, unknown>)[name]]));
  for (const name of Object.keys(calls)) {
    (Array.prototype as unknown as Record<string, unknown>)[name] = function (this: unknown, ...args: unknown[]) {
      if ((new Error().stack ?? "").split("\n").slice(2, 4).some(line => line.includes("native-runtime/canonical"))) calls[name] += 1;
      return (originals[name] as (...inner: unknown[]) => unknown).apply(this, args);
    };
  }
  try { return { value: run(), calls }; }
  finally { for (const name of Object.keys(calls)) (Array.prototype as unknown as Record<string, unknown>)[name] = originals[name]; }
}

describe("native canonical JSON digest cost", () => {
  it("builds no array and no joined string for an event whose keys are already in order", () => {
    const ordered = (value: unknown): unknown => Array.isArray(value) ? value.map(ordered)
      : value && typeof value === "object" ? Object.fromEntries(Object.keys(value).filter(key => (value as Record<string, unknown>)[key] !== undefined).sort().map(key => [key, ordered((value as Record<string, unknown>)[key])]))
      : value;
    const event = ordered(toolResultEvent(1));
    const { value, calls } = arrayWork(() => nativeSha256(event));
    expect(value).toBe(referenceSha256(event));
    expect(calls).toEqual({ map: 0, filter: 0, sort: 0, join: 0 });
  });
  it("sorts only the objects whose keys are out of order", () => {
    const event = { b: 1, a: 2, inner: { x: 1, y: 2 }, list: [{ q: 1, p: 2 }, { p: 1, q: 2 }] };
    const { calls } = arrayWork(() => nativeSha256(event));
    // Two objects are out of order ({b,a} and {q,p}); each is sorted once. The other three are written as they are.
    expect(calls).toEqual({ map: 0, filter: 0, sort: 2, join: 0 });
    // An object with an undefined value is the only one that is filtered.
    expect(arrayWork(() => nativeSha256({ a: 1, b: undefined, c: 2 })).calls).toEqual({ map: 0, filter: 1, sort: 1, join: 0 });
  });
});
