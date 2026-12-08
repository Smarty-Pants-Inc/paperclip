import { createHook, executionAsyncResource } from "node:async_hooks";
import { createWriteStream } from "node:fs";
import { createHistogram, monitorEventLoopDelay, PerformanceObserver } from "node:perf_hooks";
import { takeStatementTrace22682 } from "@paperclipai/db";

// Private replay probe. No event objects, SQL, parameters, identities or stack
// arguments go to disk. Durations are milliseconds, monotonic within a process.
const enabled = process.env.PAPERCLIP_TRACE_22682 === "1";
export let trace22682: ReturnType<typeof start> | undefined;
export function startTrace22682() {
  if (enabled && !trace22682) trace22682 = start();
}
function start() {
  const out = createWriteStream("/paperclip/trace-22682.ndjson", { flags: "a", mode: 0o600 });
  out.on("error", err => console.warn("22682 trace write failed:", err.message));
  const publishedAt = new WeakMap<object, number>();
  const delays = {
    publishToEnqueue: createHistogram(), enqueueToAuth: createHistogram(), authToSettle: createHistogram(),
    settleToSend: createHistogram(), publishToSend: createHistogram(), sendToCallback: createHistogram(),
  };
  const observe = (key: keyof typeof delays, from: number, to: number) => {
    delays[key].record(Math.max(1, Math.round((to - from) * 1000)));
  };
  let published = 0, enqueued = 0, maxDepth = 0, overflows = 0;
  const gc = { count: 0, totalMs: 0, maxMs: 0, maxObserverLagMs: 0 };
  new PerformanceObserver(list => {
    const now = performance.now();
    for (const e of list.getEntries()) {
      gc.count++; gc.totalMs += e.duration; gc.maxMs = Math.max(gc.maxMs, e.duration);
      gc.maxObserverLagMs = Math.max(gc.maxObserverLagMs, now - (e.startTime + e.duration));
    }
  }).observe({ entryTypes: ["gc"] });
  const loop = monitorEventLoopDelay({ resolution: 10 });
  loop.enable();
  // Elapsed time of JS callbacks (including preemption), not sampled CPU.
  // No per-Promise stacks or resource map. Nested callbacks keep their start.
  const stack: number[] = [];
  const tasks: { startUtc: string; ms: number; name: string }[] = [];
  const utc = (t: number) => new Date(performance.timeOrigin + t).toISOString();
  const tasksEnabled = process.env.PAPERCLIP_TRACE_22682_TASKS === "1";
  if (tasksEnabled) createHook({
    before() { stack.push(performance.now()); },
    after() {
      const from = stack.pop();
      if (from === undefined) return;
      const ms = performance.now() - from;
      if (ms <= 200) return;
      const res = executionAsyncResource() as { constructor?: { name?: string }; _onTimeout?: { name?: string } } | undefined;
      tasks.push({ startUtc: utc(from), ms, name: res?._onTimeout?.name || res?.constructor?.name || "callback" });
    },
  }).enable();
  let last = performance.now(), cpu = process.threadCpuUsage();
  takeStatementTrace22682();
  setInterval(() => {
    const now = performance.now(), used = process.threadCpuUsage();
    const stagesMs = Object.fromEntries(Object.entries(delays).map(([key, h]) => {
      const value = { count: h.count, p50: h.count ? h.percentile(50) / 1000 : null,
        p95: h.count ? h.percentile(95) / 1000 : null, max: h.count ? h.max / 1000 : null };
      h.reset(); return [key, value];
    }));
    // Actual boundaries: do not fabricate empty one-second samples during a stall.
    if (!out.destroyed) out.write(JSON.stringify({ pid: process.pid, from: utc(last), to: utc(now), windowMs: now - last,
      mainCpuMs: (used.user - cpu.user + used.system - cpu.system) / 1000,
      loopMs: { p99: loop.count ? loop.percentile(99) / 1e6 : null, max: loop.count ? loop.max / 1e6 : null },
      tasksEnabled, tasks, gc, statements: takeStatementTrace22682(), published, enqueued, maxDepth, overflows, stagesMs }) + "\n");
    cpu = used; last = now; loop.reset(); tasks.length = 0;
    gc.count = gc.totalMs = gc.maxMs = gc.maxObserverLagMs = 0;
    published = enqueued = maxDepth = overflows = 0;
  }, 1000).unref();
  return {
    publish(event: object) { published++; publishedAt.set(event, performance.now()); },
    enqueue(event: object, depth: number) {
      const at = performance.now(), pub = publishedAt.get(event);
      enqueued++; maxDepth = Math.max(maxDepth, depth);
      if (pub !== undefined) observe("publishToEnqueue", pub, at);
      return { pub, at };
    },
    since(key: keyof typeof delays, from: number | undefined, to = performance.now()) {
      if (from !== undefined) observe(key, from, to);
      return to;
    },
    overflow() { overflows++; },
  };
}
