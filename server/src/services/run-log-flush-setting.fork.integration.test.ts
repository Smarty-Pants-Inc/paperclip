import { createHash } from "node:crypto";
import { Readable } from "node:stream";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { StorageProvider } from "../storage/types.js";

// Fork-only. The server's own run-log store (getRunLogStore, the real composition) over an in-memory object store: how often a
// streaming run publishes its tail follows PAPERCLIP_RUN_LOG_OBJECT_FLUSH_MS, unset keeps the 1 s default, finalize still
// publishes at once, and a bad value is refused when the store is made.
const provider = vi.hoisted(() => ({ current: null as unknown as StorageProvider }));
vi.mock("./run-evidence-storage.js", () => ({
  resolveRunEvidenceStorage: () => ({ provider: provider.current, keyPrefix: "run-logs", tracePrefix: "provider-traces" }),
}));

async function readBody(body: AsyncIterable<Uint8Array>) {
  const chunks: Buffer[] = [];
  for await (const chunk of body) chunks.push(Buffer.from(chunk));
  return Buffer.concat(chunks);
}
function memory() {
  const objects = new Map<string, Buffer>();
  const tailPublications: number[] = [];
  const etag = (b: Buffer) => createHash("sha256").update(b).digest("hex");
  const store: StorageProvider = {
    id: "s3",
    async putObject() { throw Error("unconditional"); },
    async putObjectConditional(i) {
      const old = objects.get(i.objectKey);
      if (i.ifNoneMatch ? old : !old || etag(old) !== i.ifMatch) throw Object.assign(Error("conflict"), { name: "PreconditionFailed" });
      const b = Buffer.isBuffer(i.body) ? i.body : await readBody(i.body);
      if (i.objectKey.endsWith("/head.json")) {
        const head = JSON.parse(b.toString());
        if (head.end > 0) tailPublications.push(Date.now());
      }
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
  return { store, tailPublications };
}
const event = (seq: number) => ({ stream: "stdout" as const, chunk: `line ${seq}`, ts: "2026-12-21T00:00:00Z", seq });
const pause = (ms: number) => new Promise<void>(resolve => setTimeout(resolve, ms));
const authority = async () => undefined;

async function freshStore(flushMs: string | undefined) {
  vi.resetModules();
  if (flushMs === undefined) delete process.env.PAPERCLIP_RUN_LOG_OBJECT_FLUSH_MS;
  else process.env.PAPERCLIP_RUN_LOG_OBJECT_FLUSH_MS = flushMs;
  process.env.RUN_LOG_BASE_PATH = `/tmp/run-log-flush-setting-${process.pid}-${Math.random().toString(16).slice(2)}`;
  const { getRunLogStore } = await import("./run-log-store.js");
  return getRunLogStore();
}

describe("how often the server's run-log store publishes a streaming run's tail", () => {
  afterEach(() => { delete process.env.PAPERCLIP_RUN_LOG_OBJECT_FLUSH_MS; });

  it("publishes within about a second when the setting is unset (today's default)", async () => {
    const m = memory();
    provider.current = m.store;
    const store = await freshStore(undefined);
    const handle = await store.begin({ companyId: "company", agentId: "agent", runId: "run-default", newRun: true, assertWriterAuthority: authority });
    void store.enqueue!(handle, event(1));
    await vi.waitFor(() => expect(m.tailPublications.length).toBeGreaterThan(0), { timeout: 2_500, interval: 50 });
    await store.finalize(handle);
  });

  it("waits for the configured interval before publishing, and finalize still publishes at once", async () => {
    const m = memory();
    provider.current = m.store;
    const store = await freshStore("4000");
    const handle = await store.begin({ companyId: "company", agentId: "agent", runId: "run-slow", newRun: true, assertWriterAuthority: authority });
    void store.enqueue!(handle, event(1));
    void store.enqueue!(handle, event(2));
    await pause(1_800);
    expect(m.tailPublications).toEqual([]);
    await store.finalize(handle);
    expect(m.tailPublications.length).toBeGreaterThan(0);
    expect((await store.read(handle)).content).toContain("line 2");
  });

  it("refuses a value outside the store's range when the store is made", async () => {
    provider.current = memory().store;
    await expect(freshStore("0")).rejects.toThrow("PAPERCLIP_RUN_LOG_OBJECT_FLUSH_MS must be a whole number of milliseconds from 1 to 30000");
  });
});
