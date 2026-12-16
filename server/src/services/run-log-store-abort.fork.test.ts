import { createHash } from "node:crypto";
import { Readable } from "node:stream";
import { readFileSync } from "node:fs";
import { describe, expect, it, vi } from "vitest";
import type { StorageProvider } from "../storage/types.js";
import { objectJournalUploadSlots } from "./object-byte-journal.js";

// The server's run-log store, through its real composition over an in-memory object store. The execution handle (heartbeat/run-output.ts) opts in to publishing
// admitted bytes past its aborted signal; a native-log REPAIR (a viewer's GET that is cancelled when the last reader leaves or the preview expires) does not, so a
// cancelled repair gives its queued uploads back and cannot hold the slots a later request needs.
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
  const etag = (b: Buffer) => createHash("sha256").update(b).digest("hex");
  const gate = { held: 0, release: () => {}, promise: Promise.resolve() as Promise<void>, on: false };
  const close = () => { gate.on = true; gate.held = 0; gate.promise = new Promise<void>(resolve => { gate.release = () => { gate.on = false; resolve(); }; }); };
  const store: StorageProvider = {
    id: "s3",
    async putObject() { throw Error("unconditional"); },
    async putObjectConditional(i) {
      if (gate.on && i.objectKey.includes("/objects/")) { gate.held++; await gate.promise; }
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
  return { store, gate, close };
}
const event = (seq: number, chunk = `line ${seq}`) => ({ stream: "stdout" as const, chunk, ts: "2026-10-30T00:00:00Z", seq });
const pause = (ms: number) => new Promise<void>(resolve => setTimeout(resolve, ms));
const authority = async () => undefined;

describe("the server's run-log store, execution handles and repairs", () => {
  it("opts in at the execution's begin() in heartbeat/run-output.ts (a pin on the call site)", () => {
    const source = readFileSync(new URL("./heartbeat/run-output.ts", import.meta.url), "utf8");
    const call = source.slice(source.indexOf("runLogStore.begin({"), source.indexOf("handle = writer;"));
    expect(call).toContain("publishAdmittedBytesPastAbort: true");
  });

  it("an execution handle's admitted batches survive Stop, while a cancelled repair's queued batches do not and give their upload slots back", async () => {
    const m = memory();
    provider.current = m.store;
    process.env.RUN_LOG_BASE_PATH = `/tmp/run-log-abort-${process.pid}`;
    const { getRunLogStore } = await import("./run-log-store.js");
    const s = getRunLogStore();
    const slots = objectJournalUploadSlots();
    const writers = slots + 6;
    const base = { companyId: "company", agentId: "agent", previousStore: "s3_segments" as const, assertWriterAuthority: authority };
    // A cancelled REPAIR: more writers than slots, no opt-in, every signal aborted while their uploads are held. None of it may be published, and none may keep a slot.
    m.close();
    const repairStops = Array.from({ length: writers }, () => new AbortController());
    const repairs = await Promise.all(repairStops.map((stop, i) => s.begin({ ...base, runId: `repair-${i}`, signal: stop.signal })));
    const repairCommitted = (await Promise.all(repairs.map((handle, i) => s.enqueue!(handle, event(i + 1, `repair line ${i + 1}`)))))
      .map(item => item.committed.then(() => "committed", () => "lost"));
    await vi.waitFor(() => expect(m.gate.held).toBeGreaterThanOrEqual(1), { timeout: 5_000 });
    for (const stop of repairStops) stop.abort(new Error("reader left"));
    await pause(200);
    m.gate.release();
    const repairOutcomes = await Promise.all(repairCommitted);
    // Those whose upload was already in flight when the repair was cancelled may complete; the ones still waiting for a slot are cancelled.
    expect(repairOutcomes.filter(outcome => outcome === "lost").length).toBeGreaterThanOrEqual(writers - slots);
    // An execution handle begun after the repair's cancellation commits at once: the cancelled repairs left no waiter in front of it.
    const execStop = new AbortController();
    const exec = await s.begin({ ...base, runId: "execution", signal: execStop.signal, publishAdmittedBytesPastAbort: true });
    const execCommitted = (await s.enqueue!(exec, event(1, "execution line 1"))).committed.then(() => "committed", () => "lost");
    execStop.abort(new Error("Stop"));
    expect(await execCommitted).toBe("committed");
    const summary = await s.finalize(exec);
    expect(summary.bytes).toBeGreaterThan(0);
    expect((await s.read(exec)).content).toContain("execution line 1");
  }, 60_000);
});
