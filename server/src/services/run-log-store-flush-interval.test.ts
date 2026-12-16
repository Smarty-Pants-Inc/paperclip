import { createHash } from "node:crypto";
import { Readable } from "node:stream";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { StorageProvider } from "../storage/types.js";
import type { RunLogStore } from "./run-log-store.js";

// The object run-log store the server builds uploads a run's pending tail every OBJECT_RUN_LOG_FLUSH_MS (10 s), not
// at the store's own default (1 s). The test builds the store through getRunLogStore (the server's call site) and
// reads its observable timing on a fake clock; an orderly shutdown still flushes every in-flight tail at once.
const objects = new Map<string, Buffer>();
let puts = 0;
const etag = (b: Buffer) => createHash("sha256").update(b).digest("hex");
const provider: StorageProvider = {
  id: "s3",
  async putObject() { throw Error("unconditional"); },
  async putObjectConditional(i) {
    const old = objects.get(i.objectKey);
    if (i.ifNoneMatch ? old : !old || etag(old) !== i.ifMatch) throw Object.assign(Error("conflict"), { name: "PreconditionFailed" });
    const chunks: Buffer[] = [];
    if (Buffer.isBuffer(i.body)) chunks.push(i.body); else for await (const chunk of i.body) chunks.push(Buffer.from(chunk));
    const b = Buffer.concat(chunks);
    objects.set(i.objectKey, b);
    puts++;
    return { etag: etag(b) };
  },
  async getObject(i) {
    const b = objects.get(i.objectKey);
    if (!b) throw Object.assign(Error("missing"), { name: "NoSuchKey" });
    return { stream: Readable.from([b]), etag: etag(b) };
  },
  async headObject(i) { return { exists: objects.has(i.objectKey) }; },
  async deleteObject(i) { objects.delete(i.objectKey); },
  async listObjects(i) { return { keys: [...objects.keys()].filter(k => k.startsWith(i.prefix)) }; },
};

vi.mock("./run-evidence-storage.js", () => ({
  resolveRunEvidenceStorage: () => ({ provider, keyPrefix: "run-logs", tracePrefix: "provider-traces" }),
}));
// Keep the real store; remember the one the server built, to drive it directly (the local half would also write).
let built: RunLogStore | undefined;
vi.mock("./object-run-log-store.js", async () => {
  const actual = await vi.importActual<typeof import("./object-run-log-store.js")>("./object-run-log-store.js");
  return { ...actual, createObjectRunLogStore: (options: Parameters<typeof actual.createObjectRunLogStore>[0]) =>
    (built = actual.createObjectRunLogStore(options)) };
});

const event = (seq: number) => ({ stream: "stdout" as const, chunk: `line ${seq}`, ts: "2026-10-30T00:00:00Z", seq });
const run = { companyId: "company", agentId: "agent", runId: "run", assertWriterAuthority: async () => undefined };

describe("the object run-log flush interval the server builds", () => {
  afterEach(() => { vi.useRealTimers(); });

  it("uploads a pending tail after 10 s, not after 1 s", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    const { getRunLogStore, OBJECT_RUN_LOG_FLUSH_MS } = await import("./run-log-store.js");
    getRunLogStore();
    expect(built).toBeDefined();
    const handle = await built!.begin(run);
    const before = puts;
    const queued = await built!.enqueue!(handle, event(1));
    let committed = false;
    void queued.committed.then(() => { committed = true; });
    await vi.advanceTimersByTimeAsync(1_500);
    expect(committed).toBe(false);
    expect(puts).toBe(before);
    await vi.advanceTimersByTimeAsync(9_000);
    expect(committed).toBe(true);
    expect(puts).toBeGreaterThan(before);
    expect(OBJECT_RUN_LOG_FLUSH_MS).toBe(10_000);
  }, 30_000);

  it("an orderly shutdown flushes every in-flight tail at once, however long the interval", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] });
    const { getRunLogStore, flushInFlightRunLogMirrors } = await import("./run-log-store.js");
    getRunLogStore();
    const first = await built!.begin({ ...run, runId: "run-a" }), second = await built!.begin({ ...run, runId: "run-b" });
    const a = await built!.enqueue!(first, event(1)), b = await built!.enqueue!(second, event(1));
    let done = 0;
    void a.committed.then(() => { done++; }); void b.committed.then(() => { done++; });
    await vi.advanceTimersByTimeAsync(2_000);
    expect(done).toBe(0);
    await flushInFlightRunLogMirrors();
    await vi.advanceTimersByTimeAsync(0);
    expect(done).toBe(2);
  }, 30_000);
});
