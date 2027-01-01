// counts timers that really fired, by the line that set them; printed when the process ends
const real = globalThis.setTimeout, { performance } = require("node:perf_hooks"); const S = new Map(), T0 = performance.now(), E0 = performance.eventLoopUtilization();
const site = () => { const o = Error.stackTraceLimit; Error.stackTraceLimit = 14; const l = (new Error().stack || "").split("\n").slice(3).map(x => x.trim()); Error.stackTraceLimit = o;
  const own = l.filter(x => !/node:|node_modules|timerlog/.test(x)).slice(0, 2).map(x => x.replace(/^at /, "").replace(/file:\/\/|\/home\/runner\/work\/paperclip\/paperclip\//g, "").replace(/\?[^:)]*/g, "")); return own.join(" < ") || (l[0] || "?").slice(0, 120); };
function wrapped(fn, ms, ...a) { if (!(ms >= 250)) return real(fn, ms, ...a); const k = site(), t = performance.now();
  return real((...b) => { const r = S.get(k) || { n: 0, s: 0, max: 0 }; r.n++; const d = (performance.now() - t) / 1000; r.s += d; r.max = Math.max(r.max, d); S.set(k, r); return fn(...b); }, ms, ...a); }
Object.assign(wrapped, real); for (const s of Object.getOwnPropertySymbols(real)) Object.defineProperty(wrapped, s, Object.getOwnPropertyDescriptor(real, s)); globalThis.setTimeout = wrapped; try { require("node:timers").setTimeout = wrapped; } catch {}
const say = () => { const t = (performance.now() - T0) / 1000; if (t < 20) return; const u = performance.eventLoopUtilization(E0); const L = [...S].sort((a, b) => b[1].s - a[1].s).slice(0, 25);
  require("node:fs").writeSync(2, `\nTIMERS pid ${process.pid} alive ${t.toFixed(0)} s busy ${(u.utilization * 100).toFixed(0)}% ${(process.argv[1] || "").split("/").pop()}\n` + L.map(([k, v]) => `TIMER ${v.s.toFixed(0)} s in ${v.n}, longest ${v.max.toFixed(1)} | ${k}`).join("\n") + "\n"); };
process.on("exit", say); const every = setInterval(say, 45_000); every.unref();
