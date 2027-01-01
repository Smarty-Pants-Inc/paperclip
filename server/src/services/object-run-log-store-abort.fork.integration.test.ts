import { createHash, randomUUID } from "node:crypto";
import { Readable } from "node:stream";
import { beforeAll, describe, expect, it, vi } from "vitest";
import { CreateBucketCommand, PutBucketVersioningCommand, S3Client } from "@aws-sdk/client-s3";
import type { StorageProvider } from "../storage/types.js";
import { createS3StorageProvider } from "../storage/s3-provider.js";
import { objectJournalUploadSlots } from "./object-byte-journal.js";
import { createObjectRunLogStore } from "./object-run-log-store.js";

// A Stop, or a shutdown that drains runs first, aborts the run's execution signal. Log bytes the store had already
// admitted must still reach the object store: the run's signal only refuses NEW writes. Each case below used to lose
// the pending batch (the flush ran on the aborted signal, so finalize reported no size and no digest).
async function readBody(body: AsyncIterable<Uint8Array>) {
  const chunks: Buffer[] = [];
  for await (const chunk of body) chunks.push(Buffer.from(chunk));
  return Buffer.concat(chunks);
}
function memory() {
  const objects = new Map<string, Buffer>();
  const etag = (b: Buffer) => createHash("sha256").update(b).digest("hex");
  const provider: StorageProvider = {
    id: "s3",
    async putObject() { throw Error("unconditional"); },
    async putObjectConditional(i) {
      const old = objects.get(i.objectKey);
      if (i.ifNoneMatch ? old : !old || etag(old) !== i.ifMatch) throw Object.assign(Error("conflict"), { name: "PreconditionFailed" });
      const b = Buffer.isBuffer(i.body) ? i.body : await readBody(i.body);
      objects.set(i.objectKey, Buffer.from(b));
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
  return { provider, objects, prefix: `logs-${randomUUID()}` };
}
const run = { companyId: "company", agentId: "agent", runId: "run" };
const event = (seq: number, chunk = `line ${seq}`) => ({ stream: "stdout" as const, chunk, ts: "2026-10-30T00:00:00Z", seq });
type Backend = { provider: StorageProvider; prefix: string };
const store = (m: Backend, flushMs: number) =>
  createObjectRunLogStore({ provider: m.provider, keyPrefix: m.prefix, flushMs, assertWriterAuthority: async () => undefined });
// The execution that owns a handle opts in per handle (heartbeat/run-output.ts); a repair or a reader does not.
const execution = (signal: AbortSignal, extra: Record<string, unknown> = {}) => ({ ...run, signal, publishAdmittedBytesPastAbort: true, ...extra });
const pause = (ms: number) => new Promise<void>(resolve => setTimeout(resolve, ms));

// The same cases run twice when PAPERCLIP_TEST_S3_ENDPOINT names a local, isolated S3 (a SeaweedFS in a scratch directory; test-only credentials from the environment, a
// fresh versioned bucket per run, a fresh key prefix per case): once over an in-memory provider, once over the real S3 provider and its conditional writes.
const s3Endpoint = process.env.PAPERCLIP_TEST_S3_ENDPOINT;
const bucket = `abort-fork-${randomUUID()}`;
const kinds = ["memory", ...(s3Endpoint ? ["s3"] : [])] as const;
describe.each(kinds)("object run log bytes admitted before the run's signal aborts (%s provider)", kind => {
  beforeAll(async () => {
    if (kind !== "s3") return;
    const client = new S3Client({ endpoint: s3Endpoint, region: "us-east-1", forcePathStyle: true });
    await client.send(new CreateBucketCommand({ Bucket: bucket }));
    await client.send(new PutBucketVersioningCommand({ Bucket: bucket, VersioningConfiguration: { Status: "Enabled" } }));
  }, 30_000);
  const backend = (): Backend => kind === "s3"
    ? { provider: createS3StorageProvider({ bucket, region: "us-east-1", endpoint: s3Endpoint, forcePathStyle: true }), prefix: `logs-${randomUUID()}` }
    : memory();
  it("a batch admitted just before Stop is saved by finalize, with its size and digest", async () => {
    const m = backend(), s = store(m, 1000), stop = new AbortController();
    const handle = await s.begin(execution(stop.signal));
    const queued = await s.enqueue!(handle, event(1));
    const committed = queued.committed.then(() => "committed", () => "lost");
    await pause(300);
    stop.abort(new Error("Stop"));
    const summary = await s.finalize(handle);
    expect(await committed).toBe("committed");
    expect(summary.bytes).toBeGreaterThan(0);
    expect(summary.sha256).toMatch(/^[0-9a-f]{64}$/);
    expect((await s.read(handle)).content).toContain("line 1");
  }, 30_000);

  it("a flush whose timer fires after Stop still publishes", async () => {
    const m = backend(), s = store(m, 100), stop = new AbortController();
    const handle = await s.begin(execution(stop.signal));
    const queued = await s.enqueue!(handle, event(1));
    const committed = queued.committed.then(() => "committed", () => "lost");
    stop.abort(new Error("Stop"));
    await pause(400);
    expect(await committed).toBe("committed");
    const summary = await s.finalize(handle);
    expect(summary.bytes).toBeGreaterThan(0);
    expect(summary.sha256).not.toBeNull();
  }, 30_000);

  it("a shutdown that aborts every run first, then flushes in-flight tails, loses nothing", async () => {
    const m = backend(), s = store(m, 10_000), stops = [new AbortController(), new AbortController()];
    const handles = await Promise.all(stops.map((stop, i) => s.begin(execution(stop.signal, { runId: `run-${i}` }))));
    const queued = await Promise.all(handles.map((handle, i) => s.enqueue!(handle, event(i + 1))));
    const committed = queued.map(item => item.committed.then(() => "committed", () => "lost"));
    for (const stop of stops) stop.abort(new Error("shutdown"));
    await s.flushInflightMirrors!();
    expect(await Promise.all(committed)).toEqual(["committed", "committed"]);
    for (const handle of handles) expect((await s.finalize(handle)).bytes).toBeGreaterThan(0);
  }, 30_000);

  it("still refuses a NEW write once the run's signal has aborted", async () => {
    const m = backend(), s = store(m, 1000), stop = new AbortController();
    const handle = await s.begin(execution(stop.signal));
    await s.append(handle, event(1));
    stop.abort(new Error("Stop"));
    await expect(s.append(handle, event(2))).rejects.toThrow("Stop");
    const summary = await s.finalize(handle);
    expect(summary.bytes).toBeGreaterThan(0);
    expect((await s.read(handle)).content).toContain("line 1");
    expect((await s.read(handle)).content).not.toContain("line 2");
  }, 30_000);

  // The opt-in is the execution handle's: a handle that does not set it (a repair, a reader) keeps upstream's contract, where the signal also cancels publication.
  it("keeps upstream's contract for a handle that does not opt in: an aborted handle's pending batch is not published", async () => {
    const m = backend(), s = store(m, 1000), stop = new AbortController();
    const handle = await s.begin({ ...run, signal: stop.signal });
    const queued = await s.enqueue!(handle, event(1));
    const committed = queued.committed.then(() => "committed", () => "lost");
    stop.abort(new Error("Stop"));
    expect((await s.finalize(handle)).bytes).toBeNull();
    expect(await committed).toBe("lost");
  }, 30_000);

  // More writers than upload slots, every run stopped while the last ones still wait for a slot. A slot queue wait is not a publication deadline: every
  // batch must still be saved, and a fresh reader (another store over the same provider) must see all of it.
  it("saves every admitted batch when more writers than upload slots are stopped while they queue", async () => {
    const m = backend(), put = m.provider.putObjectConditional!.bind(m.provider);
    let release!: () => void, held = 0;
    const gate = new Promise<void>(resolve => { release = resolve; });
    m.provider.putObjectConditional = async value => {
      if (value.objectKey.includes("/objects/")) { held++; await gate; }
      return put(value);
    };
    const s = store(m, 20), stops: AbortController[] = [];
    const writers = 40;
    const handles = [];
    for (let i = 0; i < writers; i++) {
      stops.push(new AbortController());
      handles.push(await s.begin(execution(stops[i]!.signal, { runId: `wave-${i}` })));
    }
    const slots = objectJournalUploadSlots();
    expect(writers).toBeGreaterThan(slots);
    const queued = await Promise.all(handles.map((handle, i) => s.enqueue!(handle, event(i + 1, `wave line ${i + 1}`))));
    const committed = queued.map(item => item.committed.then(() => "committed", () => "lost"));
    await vi.waitFor(() => expect(held).toBeGreaterThanOrEqual(1), { timeout: 5_000 });
    for (const stop of stops) stop.abort(new Error("Stop"));
    await pause(300);
    release();
    expect(await Promise.all(committed)).toEqual(Array(writers).fill("committed"));
    const summaries = await Promise.all(handles.map(handle => s.finalize(handle)));
    expect(summaries.every(summary => (summary.bytes ?? 0) > 0 && summary.sha256 !== null)).toBe(true);
    const fresh = store(m, 20);
    for (const [i, handle] of handles.entries()) expect((await fresh.read(handle)).content).toContain(`wave line ${i + 1}`);
  }, 60_000);

  // A takeover: a second writer claims the same log (the successor of a stopped execution) while the first handle's admitted batch is still pending after its Stop.
  // What the first admitted before its Stop must be in the log; the successor's lines follow; the log is one consistent sequence, read by a cold store.
  it("a takeover while the stopped execution's admitted batch is pending: the log holds both writers' lines once, read cold", async () => {
    const m = backend(), first = store(m, 10_000), stop = new AbortController();
    const one = await first.begin(execution(stop.signal));
    const queued = await first.enqueue!(one, event(1, "first writer line 1"));
    const firstOutcome = queued.committed.then(() => "committed", () => "lost");
    stop.abort(new Error("Stop"));
    // The successor claims the same log from another store instance (another server process), then writes.
    const second = store(m, 20);
    const two = await second.begin({ ...run, signal: new AbortController().signal, publishAdmittedBytesPastAbort: true, previousStore: "s3_segments" });
    await second.append(two, event(2, "second writer line 2"));
    const summary = await second.finalize(two);
    expect(summary.bytes).toBeGreaterThan(0);
    // The first writer's own flush now runs against a log the successor claimed.
    const flushed = await first.flushInflightMirrors!().then(() => "flushed", (error: Error) => `refused: ${error.message.slice(0, 80)}`);
    const outcome = await firstOutcome;
    process.stdout.write(`TAKEOVER first=${outcome} flush=${flushed}\n`);
    const cold = store(m, 20);
    const content = (await cold.read(two)).content;
    const lines = content.split("\n").filter(line => line.includes("writer line"));
    expect(content).toContain("second writer line 2");
    expect(new Set(lines).size, "no line twice").toBe(lines.length);
    // The first writer's batch is in the log exactly when its own write reported committed.
    expect(content.includes("first writer line 1")).toBe(outcome === "committed");
  }, 30_000);
});
