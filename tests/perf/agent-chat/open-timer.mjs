// Opt-in timer for opening a standing agent chat on two or more production UI builds served by one
// disposable loopback server. It times each open from navigation start, records every request of the
// open (page and service worker) and the face each italic run is drawn with, and checks which UI
// artifact was served. It sends no model calls and starts no agent run.
//
// Usage (see README.md, "Open timer"):
//   PAPERCLIP_OPEN_TIMER_ORIGIN=http://127.0.0.1:3199 \
//   PAPERCLIP_OPEN_TIMER_DATABASE_URL=postgres://paperclip:paperclip@127.0.0.1:54329/paperclip \
//   PAPERCLIP_OPEN_TIMER_FIXTURE=test-results/agent-chat/fixture-600.json \
//   PAPERCLIP_OPEN_TIMER_CHAT_PATH=/LON/chats/history-fixture \
//   PAPERCLIP_OPEN_TIMER_COOKIE_JAR=/tmp/board.jar \
//   PAPERCLIP_OPEN_TIMER_UI_DIST_LINK=server/ui-dist \
//   PAPERCLIP_OPEN_TIMER_VARIANTS=base=/abs/dist-base,head=/abs/dist-head \
//     node tests/perf/agent-chat/open-timer.mjs > samples.jsonl
//
// Optional: PAPERCLIP_OPEN_TIMER_KINDS (afterbuild,nostore,saved), PAPERCLIP_OPEN_TIMER_ROUNDS (5),
// PAPERCLIP_OPEN_TIMER_ITALIC (1: each new row has an italic span; 0: none), PAPERCLIP_OPEN_TIMER_PHONE=1
// (390x844, DPR 3, touch, mobile UA), PAPERCLIP_OPEN_TIMER_CPU (throttle rate), PAPERCLIP_OPEN_TIMER_LATENCY_MS,
// PAPERCLIP_OPEN_TIMER_DOWN_BPS, PAPERCLIP_OPEN_TIMER_UP_BPS, PAPERCLIP_OPEN_TIMER_REQUEST_LOG (dir),
// PAPERCLIP_OPEN_TIMER_CHROME (binary, default google-chrome), PAPERCLIP_OPEN_TIMER_CHROME_CPUS (taskset list).
import { spawn } from "node:child_process";
import { mkdtempSync, readFileSync, writeFileSync, mkdirSync, symlinkSync, renameSync, unlinkSync, realpathSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";

const env = (name, fallback) => process.env[`PAPERCLIP_OPEN_TIMER_${name}`] ?? fallback;
const required = (name) => { const v = env(name); if (!v) throw new Error(`Set PAPERCLIP_OPEN_TIMER_${name}`); return v; };
const LOOPBACK = ["localhost", "127.0.0.1", "[::1]"];
const origin = new URL(required("ORIGIN")).origin;
const databaseUrl = required("DATABASE_URL");
if (!LOOPBACK.includes(new URL(origin).hostname) || !LOOPBACK.includes(new URL(databaseUrl).hostname))
  throw new Error("The open timer writes rows into the chat: use a disposable loopback server and database only");
const fixture = JSON.parse(readFileSync(required("FIXTURE"), "utf8"));
const [CO, AG, ISSUE] = [fixture.company.id, fixture.agent.id, fixture.issue.id];
const chatPath = required("CHAT_PATH");
const link = required("UI_DIST_LINK");
const kinds = env("KINDS", "afterbuild,nostore,saved").split(",");
const rounds = Number(env("ROUNDS", 5));
const italic = env("ITALIC", "1") !== "0";
const PHONE = env("PHONE") === "1", CPU = Number(env("CPU", 1));
const LAT = Number(env("LATENCY_MS", 0)), DOWN = Number(env("DOWN_BPS", -1)), UP = Number(env("UP_BPS", -1));
const REQLOG = env("REQUEST_LOG");
if (REQLOG) mkdirSync(REQLOG, { recursive: true });
const entryOf = (html) => html.match(/<script[^>]+src="(\/assets\/index-[^"]+\.js)"/)?.[1] ?? null;
// Each variant is a built UI directory; its identity is the entry script named in its index.html.
const variants = required("VARIANTS").split(",").map(s => {
  const [name, dir] = s.split("="); const dist = realpathSync(dir);
  return { name, dist, entry: entryOf(readFileSync(join(dist, "index.html"), "utf8")) };
});
if (variants.some(v => !v.entry) || new Set(variants.map(v => v.entry)).size !== variants.length)
  throw new Error("Each variant needs its own built index.html with a distinct /assets/index-*.js entry");

const postgres = createRequire(new URL("../../../packages/db/package.json", import.meta.url))("postgres");
const sql = postgres(databaseUrl, { max: 1 });
const cookies = readFileSync(required("COOKIE_JAR"), "utf8").split("\n").filter(l => l.includes("\t")).map(l => {
  const f = l.replace(/^#HttpOnly_/, "").split("\t");
  return { name: f[5], value: f[6], path: f[2], httpOnly: l.startsWith("#HttpOnly_") };
});
const sleep = (ms) => new Promise(r => setTimeout(r, ms));
const runId = Date.now().toString(36);
const work = mkdtempSync(join(tmpdir(), "open-timer-"));

// The server reads index.html per request and /assets/ names are hashed, so flipping the link switches builds.
function pointAt(dist) { const tmp = `${link}.tmp`; try { unlinkSync(tmp); } catch {} symlinkSync(dist, tmp); renameSync(tmp, link); }

async function launch(userDir = mkdtempSync(join(work, "cold-"))) {
  mkdirSync(userDir, { recursive: true });
  const port = 9300 + Math.floor(Math.random() * 500);
  const args = ["--headless=new", `--remote-debugging-port=${port}`, `--user-data-dir=${userDir}`, "--no-first-run",
    "--no-default-browser-check", "--disable-gpu", "--no-sandbox", PHONE ? "--window-size=390,844" : "--window-size=1440,900", "about:blank"];
  const bin = env("CHROME", "google-chrome"), cpus = env("CHROME_CPUS");
  const chrome = cpus ? spawn("taskset", ["-c", cpus, bin, ...args], { stdio: "ignore" }) : spawn(bin, args, { stdio: "ignore" });
  let wsUrl;
  for (let i = 0; i < 100 && !wsUrl; i++) {
    await sleep(200);
    try { wsUrl = (await (await fetch(`http://127.0.0.1:${port}/json/version`)).json()).webSocketDebuggerUrl; } catch {}
  }
  // Browser-level, flat sessions: service workers are attached too, so their own fetches are seen and throttled.
  const ws = new WebSocket(wsUrl);
  await new Promise(r => ws.addEventListener("open", r, { once: true }));
  let id = 0, pageSession = null, pageReady; const pending = new Map(), listeners = new Set(), swSessions = new Set();
  const attached = new Promise(r => { pageReady = r; });
  const raw = (method, params = {}, sessionId) => new Promise(res => {
    const i = ++id; pending.set(i, res); ws.send(JSON.stringify(sessionId ? { id: i, method, params, sessionId } : { id: i, method, params }));
    setTimeout(() => { if (pending.has(i)) { pending.delete(i); console.error("CDP timeout", method); res({ error: { message: "timeout" } }); } }, method === "Runtime.evaluate" ? 5000 : 20000);
  });
  const throttle = (s) => (LAT || DOWN > 0 || UP > 0) && raw("Network.emulateNetworkConditions", { offline: false, latency: LAT, downloadThroughput: DOWN, uploadThroughput: UP }, s);
  ws.addEventListener("message", async ev => {
    const m = JSON.parse(ev.data);
    if (m.id && pending.has(m.id)) { pending.get(m.id)(m); pending.delete(m.id); return; }
    if (m.method === "Target.attachedToTarget") {
      const { sessionId, targetInfo } = m.params;
      if (targetInfo.type === "page" && !pageSession) { pageSession = sessionId; pageReady(); }
      else if (targetInfo.type === "service_worker") { swSessions.add(sessionId); await raw("Network.enable", {}, sessionId); await throttle(sessionId); }
      return;
    }
    for (const l of listeners) l(m);
  });
  await raw("Target.setDiscoverTargets", { discover: true });
  await raw("Target.setAutoAttach", { autoAttach: true, waitForDebuggerOnStart: false, flatten: true });
  await Promise.race([attached, sleep(5000)]);
  if (!pageSession) {
    const t = (await raw("Target.getTargets")).result.targetInfos.find(x => x.type === "page");
    pageSession = (await raw("Target.attachToTarget", { targetId: t.targetId, flatten: true })).result.sessionId;
  }
  const send = (method, params = {}) => raw(method, params, pageSession);
  for (const d of ["Page", "Network", "Runtime", "DOM", "CSS"]) await send(`${d}.enable`);
  if (PHONE) {
    await send("Emulation.setDeviceMetricsOverride", { width: 390, height: 844, deviceScaleFactor: 3, mobile: true, screenOrientation: { type: "portraitPrimary", angle: 0 } });
    await send("Emulation.setTouchEmulationEnabled", { enabled: true, maxTouchPoints: 5 });
    await send("Network.setUserAgentOverride", { userAgent: "Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/151.0.0.0 Mobile Safari/537.36" });
  }
  if (CPU > 1) await send("Emulation.setCPUThrottlingRate", { rate: CPU });
  await throttle(pageSession);
  for (const c of cookies) await send("Network.setCookie", { ...c, url: origin });
  const evaluate = async (expression) => (await send("Runtime.evaluate", { returnByValue: true, expression })).result?.result?.value;
  const close = async () => { try { await raw("Browser.close"); } catch {} ws.close(); await sleep(500); chrome.kill("SIGKILL"); await sleep(300); };
  return { send, listeners, evaluate, swSessions, page: () => pageSession, close, scriptId: null };
}

// Clocks from navigation start. Seen: the previous visit's newest row painted in view. Fresh: the row added while the
// page was closed painted in view, and the live socket open. Ready: Fresh and an editable composer. "Painted in view"
// excludes rows under the loading shell and rows the thread keeps hidden until its layout settles.
const observer = (A, B) => `
  window.__clk = { t0: 0, aVis: null, bVis: null, input: null, A: ${JSON.stringify(A)}, B: ${JSON.stringify(B)} };
  const inView = (m) => {
    if (!document.body) return false;
    const n = document.evaluate("//*[contains(text(), '" + m + "')]", document.body, null, XPathResult.FIRST_ORDERED_NODE_TYPE, null).singleNodeValue;
    if (!n) return false; const b = n.getBoundingClientRect();
    return b.height > 0 && b.bottom > 0 && b.top < innerHeight && !document.querySelector('[data-testid="task-chat-history-loading"]') &&
      (!n.checkVisibility || n.checkVisibility({ visibilityProperty: true, opacityProperty: true }));
  };
  let queued = false;
  const check = () => { queued = false; const c = __clk, now = performance.now() - c.t0;
    if (c.aVis == null && inView(c.A)) c.aVis = now;
    if (c.bVis == null && inView(c.B)) c.bVis = now;
    if (c.input == null) { const i = document.querySelector('[data-testid="task-chat-composer-input"]');
      if (i && !i.disabled && !i.readOnly && i.getAttribute('aria-disabled') !== 'true' && i.getAttribute('contenteditable') !== 'false' && i.getBoundingClientRect().height > 0 &&
        (!i.checkVisibility || i.checkVisibility({ visibilityProperty: true, opacityProperty: true }))) c.input = now; }
  };
  new MutationObserver(() => { if (!queued) { queued = true; requestAnimationFrame(check); } }).observe(document, { subtree: true, childList: true, characterData: true, attributes: true });
`;

let markerN = 0;
async function addRow() {
  const marker = `QQ${runId}M${++markerN}QQ`, at = new Date();
  const body = italic ? `Status update ${marker}: the branch is *green, drawn in italic* and the review is next.` : `Status update ${marker}: the branch is green and the review is next.`;
  await sql`insert into issue_comments ${sql({ company_id: CO, issue_id: ISSUE, author_agent_id: AG, author_type: "agent", body, created_at: at, updated_at: at })}`;
  return marker;
}
async function arm(b, A, B) {
  if (b.scriptId) await b.send("Page.removeScriptToEvaluateOnNewDocument", { identifier: b.scriptId });
  b.scriptId = (await b.send("Page.addScriptToEvaluateOnNewDocument", { source: observer(A, B) })).result.identifier;
}
async function waitDone(b, maxMs = 30000) {
  let v; const start = Date.now();
  while (Date.now() - start < maxMs) {
    await sleep(100);
    v = (await b.evaluate("window.__clk && ({...window.__clk, now: performance.now() - window.__clk.t0})")) ?? v;
    if (v?.bVis != null && v?.input != null && v.now - Math.max(v.bVis, v.input) > 2000) break;
  }
  return v;
}
// After the open: the face Chrome drew the new row's italic run with, and each face's load state.
async function italicCheck(b, B) {
  await b.send("DOM.getDocument", { depth: 0 });
  const q = await b.send("DOM.performSearch", { query: `//em[contains(., 'drawn in italic')][ancestor::*[contains(., '${B}')]]` });
  let platform = null;
  if (q.result?.resultCount) {
    const r = await b.send("DOM.getSearchResults", { searchId: q.result.searchId, fromIndex: q.result.resultCount - 1, toIndex: q.result.resultCount });
    const nodeId = r.result?.nodeIds?.[0];
    if (nodeId) platform = ((await b.send("CSS.getPlatformFontsForNode", { nodeId })).result?.fonts ?? [])
      .map(f => `${f.familyName}${f.postScriptName ? "/" + f.postScriptName : ""}${f.isCustomFont ? "(web)" : "(system)"}`).join(";");
  }
  const faces = await b.evaluate(`[...document.fonts].map(f => f.family.replace(/"/g,'') + ' ' + f.style + ' ' + f.status).join('; ')`);
  return { italicPlatform: platform, faces };
}

const samples = [];
const profileDir = (v) => join(work, `kept-${v}`);
let lastB = await addRow();
for (const v of variants) { // prime each kept profile once, so "nostore" and "saved" start from a visited page
  pointAt(v.dist); await sleep(300);
  const b = await launch(profileDir(v.name));
  await arm(b, lastB, lastB); await b.send("Page.navigate", { url: origin + chatPath }); await waitDone(b); await sleep(2000);
  await b.close();
}
for (let round = 1; round <= rounds; round++) {
  for (const v of variants.map((_, i) => variants[(i + round - 1) % variants.length])) { // order rotates per round
    pointAt(v.dist); await sleep(300);
    let keep = null;
    for (const kind of kinds) {
      // afterbuild: a new profile (no cache, no storage). nostore: kept profile, site storage and worker cleared, HTTP cache kept. saved: all kept.
      const b = kind === "afterbuild" ? await launch() : (keep ??= await launch(profileDir(v.name)));
      await b.send("Page.navigate", { url: "about:blank" }); await sleep(800);
      if (kind === "nostore") await b.send("Storage.clearDataForOrigin", { origin, storageTypes: "local_storage,indexeddb,cache_storage,service_workers" });
      const A = lastB, B = await addRow();
      await arm(b, A, B);
      const reqs = new Map(), swReqs = new Map(); let docT0 = null, wsOpenTs = null, docId = null;
      const onMsg = m => {
        const p = m.params;
        if (m.sessionId && m.sessionId !== b.page()) {
          if (!b.swSessions.has(m.sessionId)) return;
          const k = p?.requestId;
          if (m.method === "Network.requestWillBeSent") swReqs.set(k, { url: p.request.url, t0: p.timestamp, bytes: 0, status: null, src: "sw-fetch" });
          else if (m.method === "Network.responseReceived") { const r = swReqs.get(k); if (r) { r.status = p.response.status; if (p.response.fromDiskCache) r.src = "sw-fetch+disk"; } }
          else if (m.method === "Network.loadingFinished") { const r = swReqs.get(k); if (r) { r.bytes = p.encodedDataLength; r.tEnd = p.timestamp; } }
          else if (m.method === "Network.loadingFailed") { const r = swReqs.get(k); if (r) r.failed = p.errorText; }
          return;
        }
        if (m.method === "Network.requestWillBeSent") {
          reqs.set(p.requestId, { url: p.request.url, t0: p.timestamp, type: p.type, cached: false, bytes: 0, status: null, src: null });
          if (p.type === "Document" && p.request.url.startsWith(origin)) { docT0 = p.timestamp; docId = p.requestId; }
        } else if (m.method === "Network.requestServedFromCache") { const r = reqs.get(p.requestId); if (r) { r.cached = true; r.src = "memory"; } }
        else if (m.method === "Network.responseReceived") {
          const r = reqs.get(p.requestId); if (!r) return; r.status = p.response.status;
          const s = p.response.fromServiceWorker ? "sw" : p.response.fromDiskCache ? "disk" : p.response.fromPrefetchCache ? "prefetch" : null;
          if (s) r.src = r.src ? `${r.src}+${s}` : s; if (s === "disk" || s === "prefetch") r.cached = true;
        } else if (m.method === "Network.loadingFinished") { const r = reqs.get(p.requestId); if (r) { r.bytes = p.encodedDataLength; r.tEnd = p.timestamp; } }
        else if (m.method === "Network.loadingFailed") { const r = reqs.get(p.requestId); if (r) { r.failed = p.errorText; r.canceled = p.canceled; } }
        else if (m.method === "Network.webSocketHandshakeResponseReceived" && wsOpenTs == null) wsOpenTs = p.timestamp;
      };
      b.listeners.add(onMsg);
      await b.send("Page.navigate", { url: origin + chatPath });
      const c = await waitDone(b);
      b.listeners.delete(onMsg);
      const servedHtml = docId ? (await b.send("Network.getResponseBody", { requestId: docId })).result?.body ?? null : null;
      const servedEntry = servedHtml ? entryOf(servedHtml) : null;
      const ital = await italicCheck(b, B);
      const ms = (t) => (t != null && docT0 != null ? Math.round((t - docT0) * 1000) : null);
      const wsOpen = ms(wsOpenTs), fresh = c?.bVis == null ? null : Math.max(c.bVis, wsOpen ?? 0);
      const path = u => { try { const x = new URL(u); return x.origin === origin ? x.pathname : x.origin + x.pathname; } catch { return u; } };
      const list = [...reqs.values()].filter(r => !r.url.startsWith("data:")), swl = [...swReqs.values()];
      const wire = [...list.filter(r => !r.cached && !(r.src ?? "").includes("sw")), ...swl.filter(r => r.src === "sw-fetch")];
      const out = { variant: v.name, servedEntry, artifactOk: servedEntry === v.entry, kind, round, italic, phone: PHONE, cpu: CPU, latencyMs: LAT, downBps: DOWN,
        seen: c?.aVis == null ? null : Math.round(c.aVis), wsOpen, fresh: fresh == null ? null : Math.round(fresh),
        ready: c?.input == null || fresh == null ? null : Math.round(Math.max(c.input, fresh)),
        requests: list.length, wireKB: Math.round(wire.reduce((a, r) => a + (r.bytes || 0), 0) / 1024),
        fontKB: Math.round(wire.filter(r => /\.woff2?$/.test(r.url)).reduce((a, r) => a + (r.bytes || 0), 0) / 1024),
        fonts: [...list, ...swl].filter(r => /\.woff2?$/.test(r.url)).map(r => `${path(r.url)}:${r.src ?? "net"}:${Math.round(r.bytes / 1024)}K@${ms(r.t0)}-${ms(r.tEnd)}`),
        failed: [...list.filter(r => r.failed && !r.canceled), ...swl.filter(r => r.failed)].map(r => `${path(r.url)}:${r.failed}`),
        httpErrors: [...list, ...swl].filter(r => r.status >= 400).map(r => `${path(r.url)}:${r.status}`),
        unfinished: [...list, ...swl].filter(r => r.tEnd == null && !r.failed && !r.cached).length, ...ital };
      console.log(JSON.stringify(out)); samples.push(out);
      if (REQLOG) writeFileSync(join(REQLOG, `${v.name}-${kind}-r${round}.json`), JSON.stringify([...list, ...swl].map(r => ({
        path: path(r.url), type: r.type ?? "sw-fetch", status: r.status, src: r.src, bytes: r.bytes, startMs: ms(r.t0), endMs: ms(r.tEnd), failed: r.failed ?? null })), null, 1));
      lastB = B;
      if (b !== keep) await b.close();
      await sleep(1000);
    }
    if (keep) await keep.close();
  }
}
await sql.end();

// Paired summary against the first variant: per kind, each other variant's Ready minus the first one's, per round.
const base = variants[0].name;
for (const v of variants.slice(1)) for (const kind of kinds) {
  const d = [];
  for (let round = 1; round <= rounds; round++) {
    const a = samples.find(s => s.variant === base && s.kind === kind && s.round === round)?.ready;
    const b = samples.find(s => s.variant === v.name && s.kind === kind && s.round === round)?.ready;
    if (a != null && b != null) d.push(b - a);
  }
  const sorted = [...d].sort((x, y) => x - y);
  console.error(JSON.stringify({ compare: `${v.name} - ${base}`, kind, readyDeltaMs: d, medianMs: sorted[Math.floor((sorted.length - 1) / 2)] ?? null, faster: d.filter(x => x < 0).length, pairs: d.length }));
}
const bad = samples.filter(s => !s.artifactOk || s.ready == null);
console.error(JSON.stringify({ opens: samples.length, wrongArtifactOrNoReady: bad.length }));
