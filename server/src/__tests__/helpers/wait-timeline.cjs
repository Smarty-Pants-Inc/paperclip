// timeline of every timer of 200 ms or more: when it was set, when it fired or was cleared, and by which line
const fs = require("node:fs"), path = require("node:path");
const dir = process.env.TL_DIR;
if (dir) {
  const t0 = Date.now(), name = (process.argv[1] || "").split("/").pop();
  let file = null; const out = [];
  const put = o => { out.push(JSON.stringify(o)); };
  const flush = () => { if (!out.length) return; file ??= path.join(dir, `${process.pid}-${require("node:worker_threads").threadId}.jsonl`); fs.appendFileSync(file, out.splice(0).join("\n") + "\n"); };
  const realSet = globalThis.setTimeout, realClear = globalThis.clearTimeout, realInt = globalThis.setInterval;
  const live = new WeakMap(), NOISE = /postgres@|TCPConnectWrap|scheduleRenewals|object-run-log-store|undici|armWarmNativeSessionIdle|native-run-trace|vitest@/;
  const site = () => { const o = Error.stackTraceLimit; Error.stackTraceLimit = 16; const l = (new Error().stack || "").split("\n").slice(3).map(x => x.trim()); Error.stackTraceLimit = o;
    const own = l.filter(x => !/node:internal|node:events|node_modules|tl\.cjs/.test(x) && !/new Promise \(<anonymous>\)/.test(x)).slice(0, 4)
      .map(x => x.replace(/^at /, "").replace(/file:\/\//g, "").replace(/\/[^ ]*?\/source\//g, "").replace(/\?[^:)]*/g, ""));
    return own.join(" < ") || (l[0] || "?").slice(0, 160); };
  function set(fn, ms, ...a) {
    if (!(ms >= 200) || typeof fn !== "function") return realSet(fn, ms, ...a);
    const rec = { s: Date.now(), ms: Math.round(ms), at: site() };
    const t = realSet((...b) => { rec.f = Date.now(); rec.end = "fired"; if (!NOISE.test(rec.at)) put(rec); return fn(...b); }, ms, ...a);
    live.set(t, rec); return t;
  }
  function clear(t) { const rec = t && typeof t === "object" ? live.get(t) : undefined; if (rec && !rec.end) { rec.f = Date.now(); rec.end = "cleared"; if (rec.f - rec.s >= 500 && !NOISE.test(rec.at)) put(rec); } return realClear(t); }
  Object.assign(set, realSet); for (const s of Object.getOwnPropertySymbols(realSet)) Object.defineProperty(set, s, Object.getOwnPropertyDescriptor(realSet, s));
  globalThis.setTimeout = set; globalThis.clearTimeout = clear;
  try { const T = require("node:timers"); T.setTimeout = set; T.clearTimeout = clear; } catch {}
  globalThis.__tlmark = (what, extra) => put({ m: what, t: Date.now(), ...extra });
  put({ m: "process", t: t0, pid: process.pid, name, argv: process.argv.slice(1, 4) });
  const { performance } = require("node:perf_hooks"); let last = performance.eventLoopUtilization();
  realInt(() => { const now = performance.eventLoopUtilization(), d = performance.eventLoopUtilization(now, last); last = now; put({ b: Math.round(d.utilization * 100), t: Date.now() }); flush(); }, 1000).unref();
  process.on("exit", flush);
}
