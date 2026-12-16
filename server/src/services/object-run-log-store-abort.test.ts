import { createHash } from "node:crypto";
import { Readable } from "node:stream";
import { describe, expect, it } from "vitest";
import type { StorageProvider } from "../storage/types.js";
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
  return { provider, objects };
}
const run = { companyId: "company", agentId: "agent", runId: "run" };
const event = (seq: number, chunk = `line ${seq}`) => ({ stream: "stdout" as const, chunk, ts: "2026-10-30T00:00:00Z", seq });
const store = (m: ReturnType<typeof memory>, flushMs: number) =>
  createObjectRunLogStore({ provider: m.provider, keyPrefix: "logs", flushMs, assertWriterAuthority: async () => undefined });
const pause = (ms: number) => new Promise<void>(resolve => setTimeout(resolve, ms));

describe("object run log bytes admitted before the run's signal aborts", () => {
  it("a batch admitted just before Stop is saved by finalize, with its size and digest", async () => {
    const m = memory(), s = store(m, 1000), stop = new AbortController();
    const handle = await s.begin({ ...run, signal: stop.signal });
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
    const m = memory(), s = store(m, 100), stop = new AbortController();
    const handle = await s.begin({ ...run, signal: stop.signal });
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
    const m = memory(), s = store(m, 10_000), stops = [new AbortController(), new AbortController()];
    const handles = await Promise.all(stops.map((stop, i) => s.begin({ ...run, runId: `run-${i}`, signal: stop.signal })));
    const queued = await Promise.all(handles.map((handle, i) => s.enqueue!(handle, event(i + 1))));
    const committed = queued.map(item => item.committed.then(() => "committed", () => "lost"));
    for (const stop of stops) stop.abort(new Error("shutdown"));
    await s.flushInflightMirrors!();
    expect(await Promise.all(committed)).toEqual(["committed", "committed"]);
    for (const handle of handles) expect((await s.finalize(handle)).bytes).toBeGreaterThan(0);
  }, 30_000);

  it("still refuses a NEW write once the run's signal has aborted", async () => {
    const m = memory(), s = store(m, 1000), stop = new AbortController();
    const handle = await s.begin({ ...run, signal: stop.signal });
    await s.append(handle, event(1));
    stop.abort(new Error("Stop"));
    await expect(s.append(handle, event(2))).rejects.toThrow("Stop");
    const summary = await s.finalize(handle);
    expect(summary.bytes).toBeGreaterThan(0);
    expect((await s.read(handle)).content).toContain("line 1");
    expect((await s.read(handle)).content).not.toContain("line 2");
  }, 30_000);
});
