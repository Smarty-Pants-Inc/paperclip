// TEST ONLY. Enable before process start; no payloads, run ids, tokens or user text are logged.
import { AsyncLocalStorage } from "node:async_hooks";
import { logger } from "../middleware/logger.js";
export const LIVE_DELIVERY_DEBUG = process.env.PAPERCLIP_LIVE_DELIVERY_DEBUG === "1";
type Samples = { n: number; totalMs: number; maxMs: number; buckets: Map<number, number> };
function samples(): Samples { return { n: 0, totalMs: 0, maxMs: 0, buckets: new Map() }; }
function add(s: Samples, ms: number) {
  s.n++; s.totalMs += ms; s.maxMs = Math.max(s.maxMs, ms);
  const bucket = ms <= 0 ? -100 : Math.ceil(Math.log2(ms) * 8);
  s.buckets.set(bucket, (s.buckets.get(bucket) ?? 0) + 1);
}
function summary(s: Samples) {
  const quantile = (q: number) => {
    let n = 0;
    for (const [bucket, count] of [...s.buckets].sort((a, b) => a[0] - b[0])) {
      n += count; if (n >= Math.ceil(s.n * q)) return Math.min(s.maxMs, 2 ** (bucket / 8));
    }
    return 0;
  };
  return { count: s.n, totalMs: s.totalMs, p50Ms: quantile(.5), p95Ms: quantile(.95), maxMs: s.maxMs };
}
// Nested names are inclusive, not additive. Per-frame totals count only outer phases.
const context = LIVE_DELIVERY_DEBUG ? new AsyncLocalStorage<{ record(name: string, ms: number): void; begin(name: string): () => void }>() : undefined;
export async function measureNamedRead<T>(name: string, read: () => Promise<T>): Promise<T> {
  const frame = context?.getStore();
  if (!frame) return read();
  const start = performance.now(); const end = frame.begin(name);
  try { return await read(); }
  finally { end(); frame.record(name, performance.now() - start); }
}
export function measureSharedRead<T>(key: string, read: () => Promise<T>): Promise<T> {
  return measureNamedRead(`shared.${key.split(":", 1)[0]}`, read);
}
// Bind these once at setup/module evaluation; disabled calls retain the original function.
export function timeLiveReadFunction<T extends (...args: any[]) => Promise<any>>(name: string, read: T): T {
  return LIVE_DELIVERY_DEBUG ? ((...args: Parameters<T>) => measureNamedRead(name, () => read(...args))) as T : read;
}
let nextSocket = 0;
export function createDeliveryDebug(companyId: string) {
  const socketId = `${process.pid}-${++nextSocket}`;
  let lastAt = performance.now();
  let counts: Record<string, Record<string, number>> = {};
  let reads: Record<string, Samples> = {};
  let frames = samples();
  let overflowAt: number | undefined;
  let resyncAt: number | undefined;
  let lastOverflowReason: string | undefined;
  const pending = new Map<symbol, { name: string; at: number }>();
  const begin = (name: string) => { const key = Symbol(); pending.set(key, { name, at: performance.now() }); return () => { pending.delete(key); }; };
  const api = {
    snapshot: (): Record<string, unknown> => ({}),
    count(kind: string, type: string) { const c = counts[kind] ??= {}; c[type] = (c[type] ?? 0) + 1; },
    emit(trigger: string, extra: Record<string, unknown> = {}) {
      const now = performance.now();
      const snapshot = api.snapshot();
      if (trigger === "busy" && !Object.keys(counts).length && !snapshot.retainedItems && !snapshot.bufferedAmount) return;
      logger.info({ schema: 1, socketId, companyId, trigger, at: new Date().toISOString(),
        intervalMs: now - lastAt, ...snapshot, counts,
        framesSent: Object.values(counts.sent ?? {}).reduce((sum, n) => sum + n, 0),
        frameReadMs: summary(frames), readMs: Object.fromEntries(Object.entries(reads).map(([name, s]) => [name, summary(s)])),
        quantiles: "log2 histogram upper bounds, <=9.1% relative bucket width",
        pendingReads: [...pending.values()].map(p => ({ name: p.name, ageMs: now - p.at })),
        overflowReason: lastOverflowReason ?? null,
        overflowToNowMs: overflowAt === undefined ? null : now - overflowAt,
        overflowToResyncMs: overflowAt === undefined || resyncAt === undefined ? null : resyncAt - overflowAt,
        resyncToNowMs: resyncAt === undefined ? null : now - resyncAt,
        ...extra }, "live-delivery-debug");
      counts = {}; reads = {}; frames = samples(); lastAt = now;
    },
    overflow(cause: string, reason: string) {
      overflowAt ??= performance.now(); lastOverflowReason = cause;
      api.emit("overflow", { reason });
    },
    newEpisode() { overflowAt = resyncAt = undefined; },
    resync() { resyncAt ??= performance.now(); api.emit("resync"); },
    frame(type: string) {
      let total = 0;
      const record = (name: string, ms: number) => add(reads[name] ??= samples(), ms);
      return {
        async read<T>(name: string, read: () => Promise<T>): Promise<T> {
          const start = performance.now(); const end = begin(name);
          try { return await context!.run({ record, begin }, read); }
          finally { const ms = performance.now() - start; total += ms; record(name, ms); end(); }
        },
        finish() { add(frames, total); api.count("processed", type); },
      };
    },
    stop() { clearInterval(timer); },
  };
  const timer = setInterval(() => api.emit("busy"), 2_000);
  timer.unref?.();
  return api;
}
