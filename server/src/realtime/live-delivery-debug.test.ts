import { afterEach, expect, it, vi } from "vitest";
import type { LiveEvent } from "@paperclipai/shared";
import { writeFileSync } from "node:fs";
const { lines } = vi.hoisted(() => ({ lines: [] as Record<string, any>[] }));
vi.mock("../middleware/logger.js", () => ({ logger: { info: (line: object, msg: string) => lines.push({ ...line, msg }) } }));
const event = (id: number, type: LiveEvent["type"] = "heartbeat.run.log", size = 0): LiveEvent => ({
  id, companyId: "offline-company", type, createdAt: "2026-12-06T00:00:00Z", payload: { runId: "run-1", chunk: "x".repeat(size) },
});
const flush = async () => { for (let n = 0; n < 800; n++) await Promise.resolve(); };
afterEach(() => { vi.useRealTimers(); vi.unstubAllEnvs(); });
async function scenario(enabled: boolean, cause: "items" | "bytes" | "bufferedAmount" | "normal" | "stalled" | "control" | "controller" | "access" | "readError") {
  vi.stubEnv("PAPERCLIP_LIVE_DELIVERY_DEBUG", enabled ? "1" : "0"); vi.resetModules(); vi.useFakeTimers();
  const module = await import("./live-event-delivery.js");
  const frames: string[] = [], closes: unknown[] = [], calls: string[] = [], errors: string[] = [];
  let release: (() => void) | undefined;
  let block = cause !== "normal";
  const gate = new Promise<void>(resolve => { release = resolve; });
  const socket = { readyState: 1, bufferedAmount: 0,
    send(text: string, callback?: (error?: Error) => void) { frames.push(text); callback?.(); },
    close(code?: number, reason?: string) {
      closes.push([code, reason]); socket.readyState = 3;
      // Unit-level simulation of the WebSocket close observer; no server is started.
      if ("debugClose" in delivery && typeof delivery.debugClose === "function") delivery.debugClose(code);
    },
  };
  const delivery = module.createLiveEventDelivery({ socket, debugCompanyId: "offline-company",
    async authorize(value, reads) {
      calls.push(`authorize:${value.id}`);
      await module.sharedDeliveryRead(reads, "run:private-not-logged", async () => {
        if (cause === "readError") throw new Error("offline read rejected");
        if (block) await gate; return true;
      });
      return value;
    },
    async decorate(value) { calls.push(`decorate:${value.id}`); return { ...value, toastEligible: true }; },
    onError(error) { errors.push(String(error)); },
  });
  delivery.receive(JSON.stringify({ type: "live.hello", version: 1 }));
  delivery.receive(JSON.stringify({ type: "live.interests", version: 1, revision: 1, runIds: ["run-1"] }));
  delivery.enqueue(event(1)); await flush();
  if (cause === "items") for (let id = 2; id < 1003; id++) delivery.enqueue(event(id));
  if (cause === "bytes") delivery.enqueue(event(2, "heartbeat.run.log", module.LIVE_DELIVERY_MAX_BYTES));
  if (cause === "bufferedAmount") { socket.bufferedAmount = module.LIVE_DELIVERY_MAX_BYTES; delivery.enqueue(event(2)); }
  if (cause === "control") {
    socket.bufferedAmount = module.LIVE_DELIVERY_MAX_BYTES;
    delivery.receive(JSON.stringify({ type: "live.interests", version: 1, revision: 2, runIds: ["run-1"] }));
  }
  if (cause === "controller") delivery.requestResync();
  const supportsAccess = "invalidateAccess" in delivery && typeof delivery.invalidateAccess === "function";
  if (cause === "access") {
    if ("invalidateAccess" in delivery && typeof delivery.invalidateAccess === "function") delivery.invalidateAccess();
    block = false; release!(); await flush();
  }
  if (cause === "normal") {
    delivery.enqueue(event(2, "heartbeat.run.status")); await flush();
    delivery.receive(JSON.stringify({ type: "live.interests", version: 1, revision: 2, runIds: [] }));
    delivery.enqueue(event(3)); delivery.enqueue(event(4)); await flush();
  }
  await vi.advanceTimersByTimeAsync(4_000);
  await vi.advanceTimersByTimeAsync(1_000);
  block = false; release!(); await flush();
  const metrics = delivery.metrics(); delivery.dispose();
  const timers = vi.getTimerCount(); vi.useRealTimers();
  return { frames, closes, calls, errors, metrics, timers, supportsAccess };
}
it.each(["normal", "items", "bytes", "bufferedAmount", "stalled", "control", "controller", "access", "readError"] as const)("has identical wire bytes, close calls, reads and metrics with debug off/on: %s", async cause => {
  lines.length = 0;
  const off = await scenario(false, cause);
  expect(lines).toEqual([]); expect(off.timers).toBe(0);
  const on = await scenario(true, cause);
  expect(on).toEqual(off); expect(on.timers).toBe(0);
  expect(lines.length).toBeGreaterThan(0);
  expect(lines.every(line => line.msg === "live-delivery-debug" && line.companyId === "offline-company")).toBe(true);
  expect(JSON.stringify(lines)).not.toContain("private-not-logged");
  expect(lines.some(line => line.readMs?.["shared.run"]?.count > 0)).toBe(true);
  const busy = lines.filter(line => line.trigger === "busy");
  for (let i = 1; i < busy.length; i++) expect(Date.parse(busy[i].at) - Date.parse(busy[i - 1].at)).toBeGreaterThanOrEqual(2_000);
  if (["items", "bytes", "bufferedAmount"].includes(cause)) {
    expect(lines.some(line => line.trigger === "overflow" && line.overflowReason === cause)).toBe(true);
    expect(lines.some(line => line.trigger === "close-requested" && line.closeCode === 1013)).toBe(true);
  }
  if (cause === "readError") {
    expect(on.errors).toEqual(["Error: offline read rejected"]);
    expect(lines.some(line => line.trigger === "overflow" && line.overflowReason === "read_error")).toBe(true);
  }
  if (cause === "control") expect(lines.some(line => line.trigger === "overflow" && line.overflowReason === "bufferedAmount")).toBe(true);
  if (cause === "controller") expect(lines.some(line => line.trigger === "overflow" && line.overflowReason === "controller_change")).toBe(true);
  if (cause === "access") expect(on.calls.filter(call => call.startsWith("authorize:")).length).toBe(on.supportsAccess ? 2 : 1);
  if (cause === "normal") expect(lines.some(line => line.counts.droppedProject?.["heartbeat.run.log"] === 1)).toBe(true);
  const output = process.env.PAPERCLIP_DEBUG_EVIDENCE;
  if (output) {
    writeFileSync(`${output}/${cause}.jsonl`, lines.map(line => JSON.stringify(line)).join("\n") + "\n");
    writeFileSync(`${output}/${cause}-parity.json`, JSON.stringify({ disabledDiagnosticLines: 0, enabledDiagnosticLines: lines.length, off, on }, null, 2) + "\n");
  }
});
it("reports bounded per-frame and named-read quantiles without retaining individual samples", async () => {
  vi.stubEnv("PAPERCLIP_LIVE_DELIVERY_DEBUG", "1"); vi.resetModules(); vi.useFakeTimers(); lines.length = 0;
  const { createDeliveryDebug } = await import("./live-delivery-debug.js");
  const debug = createDeliveryDebug("offline-company");
  for (const ms of [1, 2, 3, 8]) {
    const frame = debug.frame("heartbeat.run.log");
    const pending = frame.read("authorize", () => new Promise<void>(resolve => setTimeout(resolve, ms)));
    await vi.advanceTimersByTimeAsync(ms); await pending; frame.finish();
  }
  debug.emit("unit-quantiles"); debug.stop();
  expect(lines).toHaveLength(1);
  expect(lines[0].frameReadMs).toMatchObject({ count: 4, totalMs: 14, p50Ms: 2, p95Ms: 8, maxMs: 8 });
  expect(lines[0].readMs.authorize).toEqual(lines[0].frameReadMs);
  expect(vi.getTimerCount()).toBe(0);
  if (process.env.PAPERCLIP_DEBUG_EVIDENCE) writeFileSync(`${process.env.PAPERCLIP_DEBUG_EVIDENCE}/quantiles.jsonl`, JSON.stringify(lines[0]) + "\n");
});
