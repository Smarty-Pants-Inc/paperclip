// Opt-in timer for opening a standing agent chat on two or more production UI builds served by one
// disposable loopback server. It times each open from navigation start, records every request of the
// open (page and service worker) and the face of the new row's italic run, and checks which UI
// artifact was served. It sends no model calls and starts no agent run.
//
// Usage (see README.md, "Open timer"):
//   PAPERCLIP_OPEN_TIMER_ORIGIN=http://127.0.0.1:3199 \
//   PAPERCLIP_OPEN_TIMER_DATABASE_URL=postgres://paperclip@127.0.0.1:54329/chat_test \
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
import { createHash } from "node:crypto";
import { once } from "node:events";
import { mkdtempSync, readFileSync, writeFileSync, mkdirSync, symlinkSync, renameSync, unlinkSync, realpathSync } from "node:fs";
import { rm } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";

const env = (name, fallback) => process.env[`PAPERCLIP_OPEN_TIMER_${name}`] ?? fallback;
const required = (name) => { const v = env(name); if (!v) throw new Error(`Set PAPERCLIP_OPEN_TIMER_${name}`); return v; };
// Never forward the original error or its cause: URL inputs, paths and driver options can contain credentials.
function withSetting(name, read) {
  try { return read(); } catch { throw new Error(`Check PAPERCLIP_OPEN_TIMER_${name}`); }
}
function temporaryFolder(prefix) {
  try { return mkdtempSync(prefix); } catch { throw new Error("Cannot create a temporary folder; check TMPDIR"); }
}
function loopbackUrl(name, protocols) {
  const url = URL.parse(required(name));
  if (!url || !protocols.includes(url.protocol) || !["localhost", "127.0.0.1", "[::1]"].includes(url.hostname))
    throw new Error(`PAPERCLIP_OPEN_TIMER_${name} must use a disposable loopback URL`);
  return url;
}
const server = loopbackUrl("ORIGIN", ["http:", "https:"]);
if (server.username || server.password || server.search || server.hash || server.pathname !== "/")
  throw new Error("PAPERCLIP_OPEN_TIMER_ORIGIN must be an origin without credentials, path, query or fragment");
const origin = server.origin;
const database = loopbackUrl("DATABASE_URL", ["postgres:", "postgresql:"]);
// The driver sends query parameters to PostgreSQL as connection settings, so ?database= replaces the database in the path.
if (!database.pathname.endsWith("_test") || database.search || database.hash)
  throw new Error("PAPERCLIP_OPEN_TIMER_DATABASE_URL must name a database ending in _test, with no query or fragment");
const databaseUrl = database.href;
const [CO, AG, ISSUE] = withSetting("FIXTURE", () => {
  const fixture = JSON.parse(readFileSync(required("FIXTURE"), "utf8"));
  return [fixture.company.id, fixture.agent.id, fixture.issue.id];
});
const chatPath = required("CHAT_PATH");
if (!chatPath.startsWith("/") || chatPath.startsWith("//") || chatPath.includes("\\") || URL.parse(chatPath, origin)?.origin !== origin)
  throw new Error("PAPERCLIP_OPEN_TIMER_CHAT_PATH must be a local path");
const link = required("UI_DIST_LINK");
const kinds = env("KINDS", "afterbuild,nostore,saved").split(",");
if (kinds.some(kind => !["afterbuild", "nostore", "saved"].includes(kind)))
  throw new Error("Check PAPERCLIP_OPEN_TIMER_KINDS");
const rounds = Number(env("ROUNDS", 5));
const italic = env("ITALIC", "1") !== "0";
const PHONE = env("PHONE") === "1", CPU = Number(env("CPU", 1));
const LAT = Number(env("LATENCY_MS", 0)), DOWN = Number(env("DOWN_BPS", -1)), UP = Number(env("UP_BPS", -1));
const REQLOG = env("REQUEST_LOG");
if (REQLOG) withSetting("REQUEST_LOG", () => mkdirSync(REQLOG, { recursive: true }));
const entryOf = (html) => html.match(/<script[^>]+src="(\/assets\/index-[\w.-]+\.js)"/)?.[1] ?? null;

// Keep paths for request evidence, not credentials, query strings, fragments or opaque URL payloads.
function requestPath(value) {
  const url = URL.parse(value);
  if (!url || !["http:", "https:"].includes(url.protocol)) return "[redacted]";
  return url.origin === origin ? url.pathname : url.origin + url.pathname;
}
const failure = text => /^net::ERR_[A-Z0-9_]+$/.test(text) ? text : "failed";
// readBrandedStaticIndexHtml replaces the contents of these three marked blocks. Keep
// their boundaries and every byte outside them, including whitespace and preload links.
function htmlSha256(html) {
  for (const block of ["FAVICON", "RUNTIME_BRANDING", "OPEN_GRAPH"]) {
    const start = `<!-- PAPERCLIP_${block}_START -->`, end = `<!-- PAPERCLIP_${block}_END -->`;
    const i = html.indexOf(start), j = html.indexOf(end);
    if (i >= 0 && j > i) html = html.slice(0, i + start.length) + html.slice(j);
  }
  return createHash("sha256").update(html).digest("hex");
}
// injectUiCspNonceMeta adds exactly one tag just inside <head> (or before headless HTML).
function servedIdentity(html) {
  const nonce = /(?:(<head\b[^>]*>)\n    |^)<meta property="csp-nonce" nonce="[A-Za-z0-9+/]{22}==" \/>/i;
  return htmlSha256(html.replace(nonce, "$1"));
}
const variants = withSetting("VARIANTS", () => required("VARIANTS").split(",").map(s => {
  const [name, dir] = s.split("=");
  if (!/^[\w-][\w.-]*$/.test(name)) throw new Error("Invalid variant label");
  const dist = realpathSync(dir);
  return { name, dist, sha256: htmlSha256(readFileSync(join(dist, "index.html"), "utf8")) };
}));
if (new Set(variants.map(v => v.sha256)).size !== variants.length)
  throw new Error("PAPERCLIP_OPEN_TIMER_VARIANTS: indistinguishable builds; use distinct index.html files");
if (new Set(variants.map(v => v.name)).size !== variants.length) throw new Error("PAPERCLIP_OPEN_TIMER_VARIANTS: use distinct names");

const postgres = createRequire(new URL("../../../packages/db/package.json", import.meta.url))("postgres");
const sql = withSetting("DATABASE_URL", () => postgres(databaseUrl, { max: 1, onnotice() {} }));
const jar = withSetting("COOKIE_JAR", () => readFileSync(required("COOKIE_JAR"), "utf8"));
const cookies = jar.split("\n").filter(l => l.includes("\t")).map(l => {
  const f = l.replace(/^#HttpOnly_/, "").split("\t");
  return { name: f[5], value: f[6], path: f[2], httpOnly: l.startsWith("#HttpOnly_") };
});
const sleep = (ms) => new Promise(r => setTimeout(r, ms));
const runId = Date.now().toString(36);
const work = temporaryFolder(join(tmpdir(), "open-timer-"));
const browsers = new Set(); // Closes each Chrome that this run started and that still runs.
// Runs when this module ends, also on an error. Report a failed cleanup without hiding that error.
await using _cleanup = { async [Symbol.asyncDispose]() {
  const report = text => { console.error(text); process.exitCode = 1; };
  for (const close of browsers) await close();
  await sql.end({ timeout: 5 }).catch(() => report("Close failed; check PAPERCLIP_OPEN_TIMER_DATABASE_URL"));
  // Chrome's helper processes can write for a moment after it exits, so allow retries.
  await rm(work, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 })
    .catch(() => report("Cannot remove this run's temporary folder; check TMPDIR"));
} };

// The server reads index.html per request and /assets/ names are hashed, so flipping the link switches builds.
function pointAt(dist) {
  withSetting("UI_DIST_LINK", () => {
    const tmp = `${link}.tmp`;
    try { unlinkSync(tmp); } catch {}
    symlinkSync(dist, tmp);
    renameSync(tmp, link);
  });
}

async function launch(userDir = temporaryFolder(join(work, "cold-"))) {
  try { mkdirSync(userDir, { recursive: true }); } catch { throw new Error("Cannot create a browser profile; check TMPDIR"); }
  const port = 9300 + Math.floor(Math.random() * 500);
  const args = ["--headless=new", `--remote-debugging-port=${port}`, `--user-data-dir=${userDir}`, "--no-first-run",
    "--no-default-browser-check", "--disable-gpu", "--no-sandbox", PHONE ? "--window-size=390,844" : "--window-size=1440,900", "about:blank"];
  const bin = env("CHROME", "google-chrome"), cpus = env("CHROME_CPUS");
  let chrome;
  try {
    chrome = cpus ? spawn("taskset", ["-c", cpus, bin, ...args], { stdio: "ignore" }) : spawn(bin, args, { stdio: "ignore" });
    await once(chrome, "spawn");
  } catch { throw new Error("Check PAPERCLIP_OPEN_TIMER_CHROME and PAPERCLIP_OPEN_TIMER_CHROME_CPUS"); }
  const exited = new Promise(r => chrome.once("exit", r));
  let wsUrl, ws;
  const close = async () => {
    browsers.delete(close);
    if (ws?.readyState === WebSocket.OPEN) { await raw("Browser.close"); ws.close(); await sleep(500); }
    chrome.kill("SIGKILL"); await exited; await sleep(300);
  };
  browsers.add(close);
  for (let i = 0; i < 100 && !wsUrl; i++) {
    await sleep(200);
    try { wsUrl = (await (await fetch(`http://127.0.0.1:${port}/json/version`)).json()).webSocketDebuggerUrl; } catch {}
  }
  if (!wsUrl) throw new Error("Browser did not start; check PAPERCLIP_OPEN_TIMER_CHROME and PAPERCLIP_OPEN_TIMER_CHROME_CPUS");
  // Browser-level, flat sessions: service workers are attached too, so their own fetches are seen and throttled.
  ws = withSetting("CHROME", () => new WebSocket(wsUrl));
  await new Promise(r => ws.addEventListener("open", r, { once: true }));
  let id = 0, pageSession = null, pageReady; const pending = new Map(), listeners = new Set(), swSessions = new Set();
  const attached = new Promise(r => { pageReady = r; });
  const raw = (method, params = {}, sessionId) => new Promise(res => {
    const i = ++id;
    const timeout = setTimeout(() => {
      pending.delete(i); console.error("CDP timeout", method); res({ error: { message: "timeout" } });
    }, method === "Runtime.evaluate" ? 5000 : 20000);
    pending.set(i, result => { clearTimeout(timeout); res(result); });
    ws.send(JSON.stringify(sessionId ? { id: i, method, params, sessionId } : { id: i, method, params }));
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
  await send("Runtime.addBinding", { name: "__openTimerPaint" });
  if (PHONE) {
    await send("Emulation.setDeviceMetricsOverride", { width: 390, height: 844, deviceScaleFactor: 3, mobile: true, screenOrientation: { type: "portraitPrimary", angle: 0 } });
    await send("Emulation.setTouchEmulationEnabled", { enabled: true, maxTouchPoints: 5 });
    await send("Network.setUserAgentOverride", { userAgent: "Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/151.0.0.0 Mobile Safari/537.36" });
  }
  if (CPU > 1) await send("Emulation.setCPUThrottlingRate", { rate: CPU });
  await throttle(pageSession);
  for (const c of cookies) await send("Network.setCookie", { ...c, url: origin });
  const evaluate = async (expression) => (await send("Runtime.evaluate", { returnByValue: true, expression })).result?.result?.value;
  return { send, listeners, evaluate, swSessions, page: () => pageSession, close, scriptId: null };
}

// Clocks from navigation start. Seen: row A painted in view, the newest row this kept profile displayed before (a new
// profile has none: the newest row already in the chat). Fresh: row B, added while the page was closed, painted in view,
// and the live socket open. Ready: Fresh and an editable composer. "Painted in view" excludes rows under the loading
// shell and rows the thread keeps hidden until its layout settles.
const observer = (A, B) => `
  window.__clk = { t0: 0, aVis: null, bVis: null, mounted: null, A: ${JSON.stringify(A ?? null)}, B: ${JSON.stringify(B)} };
  const inView = (m) => {
    if (!document.body) return false;
    const n = document.evaluate("//*[contains(text(), '" + m + "')]", document.body, null, XPathResult.FIRST_ORDERED_NODE_TYPE, null).singleNodeValue;
    if (!n) return false; const b = n.getBoundingClientRect();
    return b.height > 0 && b.bottom > 0 && b.top < innerHeight && !document.querySelector('[data-testid="task-chat-history-loading"]') &&
      (!n.checkVisibility || n.checkVisibility({ visibilityProperty: true, opacityProperty: true }));
  };
  let queued = false, notified = false;
  const check = () => { queued = false; const c = __clk, now = performance.now() - c.t0;
    if (c.aVis == null && c.A && inView(c.A)) c.aVis = now;
    if (c.bVis == null && inView(c.B)) c.bVis = now;
    if (c.mounted == null && document.querySelector('[data-testid="task-chat-composer-input"]')) c.mounted = now;
    if (!notified && c.bVis != null && c.mounted != null) { notified = true; window.__openTimerPaint(""); }
  };
  new MutationObserver(() => { if (!queued) { queued = true; requestAnimationFrame(check); } }).observe(document, { subtree: true, childList: true, characterData: true, attributes: true });
`;

let markerN = 0;
async function addRow() {
  const marker = `QQ${runId}M${++markerN}QQ`, at = new Date();
  const body = italic ? `Status update ${marker}: the branch is *green, drawn in italic* and the review is next.` : `Status update ${marker}: the branch is green and the review is next.`;
  try {
    await sql`insert into issue_comments ${sql({ company_id: CO, issue_id: ISSUE, author_agent_id: AG, author_type: "agent", body, created_at: at, updated_at: at })}`;
  } catch { throw new Error("Insert failed; check PAPERCLIP_OPEN_TIMER_DATABASE_URL and PAPERCLIP_OPEN_TIMER_FIXTURE"); }
  return marker;
}
async function arm(b, A, B) {
  if (b.scriptId) await b.send("Page.removeScriptToEvaluateOnNewDocument", { identifier: b.scriptId });
  b.scriptId = (await b.send("Page.addScriptToEvaluateOnNewDocument", { source: observer(A, B) })).result.identifier;
}
// TaskChatComposer puts the test id on a wrapper around a rich editor or a textarea.
// Run in the page. Test the real hit target, then leave the caret at the end for a reversible edit.
function focusComposer() {
  const root = document.querySelector('[data-testid="task-chat-composer-input"]');
  const selector = 'textarea, input:not([type]), input[type="text"], [contenteditable]:not([contenteditable="false"])';
  const field = root?.matches(selector) ? root : root?.querySelector(selector);
  if (!field || field.matches(':disabled, [contenteditable="false"]') || field.readOnly ||
      field.closest('[inert], [aria-disabled="true"], [aria-readonly="true"]') ||
      (!field.isContentEditable && !field.matches("textarea, input")) || getComputedStyle(field).pointerEvents === "none" ||
      !field.checkVisibility({ visibilityProperty: true, opacityProperty: true })) return false;
  const box = field.getBoundingClientRect();
  const x = (Math.max(0, box.left) + Math.min(innerWidth, box.right)) / 2;
  const y = (Math.max(0, box.top) + Math.min(innerHeight, box.bottom)) / 2;
  if (!box.width || !box.height || !field.contains(document.elementFromPoint(x, y))) return false;
  field.focus({ preventScroll: true });
  if (document.activeElement !== field) return false;
  if (field.isContentEditable) {
    const range = document.createRange();
    range.selectNodeContents(field); range.collapse(false);
    getSelection().removeAllRanges(); getSelection().addRange(range);
  } else field.setSelectionRange(field.value.length, field.value.length);
  const value = () => field.isContentEditable ? field.textContent : field.value;
  const before = value();
  window.__composerCheck = suffix => document.activeElement === field && root.contains(field) && value() === before + suffix;
  return true;
}

async function probeComposer(b) {
  if (!await b.evaluate(`(${focusComposer})()`)) return undefined; // not focusable yet
  const press = async (key, code, windowsVirtualKeyCode, text) => {
    const params = { key, code, windowsVirtualKeyCode };
    await b.send("Input.dispatchKeyEvent", { ...params, type: "keyDown", text });
    await b.send("Input.dispatchKeyEvent", { ...params, type: "keyUp" });
  };
  await press("x", "KeyX", 88, "x");
  const at = await b.evaluate('window.__composerCheck("x") ? performance.now() : null');
  if (at == null) return null; // never backspace over existing text when typing was blocked
  await press("Backspace", "Backspace", 8);
  return await b.evaluate('window.__composerCheck("")') ? at : null;
}

// Track only this company's live stream, not an unrelated socket or an earlier, closed connection.
const liveUrl = withSetting("FIXTURE", () => new URL(`/api/companies/${encodeURIComponent(CO)}/events/ws`, origin.replace(/^http/, "ws")));
function trackLiveSocket() {
  const sockets = new Map();
  return {
    observe(method, p) {
      if (method === "Network.webSocketCreated") {
        const url = URL.parse(p.url);
        if (url?.origin === liveUrl.origin && url.pathname === liveUrl.pathname) sockets.set(p.requestId, null);
      } else if (method === "Network.webSocketHandshakeResponseReceived" && sockets.has(p.requestId) && p.response.status === 101) {
        sockets.set(p.requestId, p.timestamp);
      } else if (method === "Network.webSocketClosed" || method === "Network.webSocketFrameError" ||
          ((method === "Network.webSocketFrameSent" || method === "Network.webSocketFrameReceived") && p.response.opcode === 8)) {
        sockets.delete(p.requestId);
      }
    },
    open: () => [...sockets.values()].find(ts => ts != null) ?? null,
  };
}

// Don't round Ready up to the next 100 ms clock read: wake on the row/field paint or handshake.
function nextObservation(b) {
  return new Promise(resolve => {
    const finish = () => { clearTimeout(timer); b.listeners.delete(onMsg); resolve(); };
    const onMsg = m => {
      if (m.sessionId === b.page() && (m.method === "Network.webSocketHandshakeResponseReceived" ||
          (m.method === "Runtime.bindingCalled" && m.params.name === "__openTimerPaint"))) finish();
    };
    const timer = setTimeout(finish, 100);
    b.listeners.add(onMsg);
  });
}

async function waitDone(b, live, maxMs = 30000) {
  let v, input, wsOpenTs, doneAt;
  const probe = async () => {
    const socket = live.open();
    input = await probeComposer(b);
    // The same socket must stay open through the edit, not through the later request observation.
    wsOpenTs = socket === live.open() ? socket : null;
    if (input !== undefined) doneAt = Date.now();
  };
  const start = Date.now();
  while (Date.now() - start < maxMs) {
    await nextObservation(b);
    v = await b.evaluate("window.__clk");
    if (v?.bVis == null || v.mounted == null) continue;
    // Wait for the socket and a focusable field until the deadline, but send at most one test character. Unmeasured visits don't type.
    if (!live) doneAt ??= Date.now();
    else if (input === undefined && live.open() != null) await probe();
    if (doneAt && Date.now() - doneAt > 2000) break; // Two more seconds of requests.
  }
  // Diagnose the gates independently even when a missing row or socket prevented Ready.
  if (live && input === undefined) await probe();
  return { ...v, input, wsOpenTs };
}
// After the open: the face Chrome drew the new row's italic run with, and each face's load state.
async function italicCheck(b, B) {
  const faces = await b.evaluate(`[...document.fonts].map(f => f.family.replace(/"/g,'') + ' ' + f.style + ' ' + f.status).join('; ')`);
  if (!italic) return { italicPlatform: null, italicMissing: false, faces };

  // addRow writes one Markdown paragraph. Only its own emphasis can prove which face was drawn.
  await b.send("DOM.getDocument", { depth: 0 });
  const query = `//p[contains(., '${B}')]//em[contains(., 'drawn in italic')]`;
  const q = await b.send("DOM.performSearch", { query });
  let platform = null;
  if (q.result?.resultCount === 1) {
    const r = await b.send("DOM.getSearchResults", { searchId: q.result.searchId, fromIndex: 0, toIndex: 1 });
    const nodeId = r.result?.nodeIds?.[0];
    if (nodeId) platform = ((await b.send("CSS.getPlatformFontsForNode", { nodeId })).result?.fonts ?? [])
      .map(f => `${f.familyName}${f.postScriptName ? "/" + f.postScriptName : ""}${f.isCustomFont ? "(web)" : "(system)"}`).join(";");
  }
  return { italicPlatform: platform || null, italicMissing: !platform, faces };
}

const samples = [];
const profileDir = (v) => join(work, `kept-${v}`);
let lastB = await addRow();
const displayed = new Map(); // The newest row that each build's kept profile really had in view.
// An unmeasured open with the kept profile, in its own browser, so that the profile has displayed the newest row.
async function visit(v) {
  const b = await launch(profileDir(v.name));
  await arm(b, lastB, lastB); await b.send("Page.navigate", { url: origin + chatPath });
  if ((await waitDone(b)).bVis != null) displayed.set(v.name, lastB);
  await sleep(2000);
  await b.close();
}
for (const v of variants) { // prime each kept profile once, so "nostore" and "saved" start from a visited page
  pointAt(v.dist); await sleep(300);
  await visit(v);
}
for (let round = 1; round <= rounds; round++) {
  for (const v of variants.map((_, i) => variants[(i + round - 1) % variants.length])) { // order rotates per round
    pointAt(v.dist); await sleep(300);
    let keep = null;
    for (const kind of kinds) {
      // afterbuild: a new profile (no cache, no storage). nostore: kept profile, site storage and worker cleared, HTTP cache kept. saved: all kept.
      // Each round visits the kept profile first, for every build, so both sides of a pair had the same preparation.
      // Visit again if another kind added a row since: two rows back can be out of view on a phone.
      if (kind !== "afterbuild" && (!keep || displayed.get(v.name) !== lastB)) {
        await keep?.close();
        await visit(v);
        keep = await launch(profileDir(v.name));
      }
      const b = kind === "afterbuild" ? await launch() : keep;
      await b.send("Page.navigate", { url: "about:blank" }); await sleep(800);
      if (kind === "nostore") await b.send("Storage.clearDataForOrigin", { origin, storageTypes: "local_storage,indexeddb,cache_storage,service_workers" });
      const A = b === keep ? displayed.get(v.name) : lastB, B = await addRow();
      await arm(b, A, B);
      const reqs = new Map(), swReqs = new Map(), live = trackLiveSocket();
      const frameId = (await b.send("Page.getFrameTree")).result.frameTree.frame.id;
      let docT0 = null, docId = null;
      const onMsg = m => {
        const p = m.params;
        if (m.sessionId && m.sessionId !== b.page()) {
          if (!b.swSessions.has(m.sessionId)) return;
          const k = p?.requestId;
          if (m.method === "Network.requestWillBeSent") swReqs.set(k, { url: p.request.url, method: p.request.method, t0: p.timestamp, bytes: 0, status: null, src: "sw-fetch" });
          else if (m.method === "Network.responseReceived") { const r = swReqs.get(k); if (r) { r.status = p.response.status; if (p.response.fromDiskCache) r.src = "sw-fetch+disk"; } }
          else if (m.method === "Network.loadingFinished") { const r = swReqs.get(k); if (r) { r.bytes = p.encodedDataLength; r.tEnd = p.timestamp; } }
          else if (m.method === "Network.loadingFailed") { const r = swReqs.get(k); if (r) r.failed = failure(p.errorText); }
          return;
        }
        if (m.method === "Network.requestWillBeSent") {
          reqs.set(p.requestId, { url: p.request.url, method: p.request.method, t0: p.timestamp, type: p.type, cached: false, bytes: 0, status: null, src: null });
          if (p.type === "Document" && p.frameId === frameId && URL.parse(p.request.url)?.origin === origin) { docT0 = p.timestamp; docId = p.requestId; }
        } else if (m.method === "Network.requestServedFromCache") { const r = reqs.get(p.requestId); if (r) { r.cached = true; r.src = "memory"; } }
        else if (m.method === "Network.responseReceived") {
          const r = reqs.get(p.requestId); if (!r) return; r.status = p.response.status;
          const s = p.response.fromServiceWorker ? "sw" : p.response.fromDiskCache ? "disk" : p.response.fromPrefetchCache ? "prefetch" : null;
          if (s) r.src = r.src ? `${r.src}+${s}` : s; if (s === "disk" || s === "prefetch") r.cached = true;
        } else if (m.method === "Network.loadingFinished") { const r = reqs.get(p.requestId); if (r) { r.bytes = p.encodedDataLength; r.tEnd = p.timestamp; } }
        else if (m.method === "Network.loadingFailed") { const r = reqs.get(p.requestId); if (r) { r.failed = failure(p.errorText); r.canceled = p.canceled; } }
        else if (m.method?.startsWith("Network.webSocket")) live.observe(m.method, p);
      };
      b.listeners.add(onMsg);
      await b.send("Page.navigate", { url: origin + chatPath });
      const c = await waitDone(b, live);
      b.listeners.delete(onMsg);
      const doc = docId ? (await b.send("Network.getResponseBody", { requestId: docId })).result : null;
      const servedHtml = doc?.base64Encoded ? Buffer.from(doc.body, "base64").toString("utf8") : doc?.body;
      const servedEntry = servedHtml ? entryOf(servedHtml) : null;
      const servedHtmlSha256 = servedHtml ? servedIdentity(servedHtml) : null;
      const artifactOk = servedHtmlSha256 === v.sha256;
      const ital = await italicCheck(b, B);
      const ms = (t) => (t != null && docT0 != null ? Math.round((t - docT0) * 1000) : null);
      const wsOpen = ms(c.wsOpenTs), fresh = c.bVis == null || wsOpen == null ? null : Math.max(c.bVis, wsOpen);
      const list = [...reqs.values()].filter(r => !r.url.startsWith("data:")), swl = [...swReqs.values()];
      const wire = [...list.filter(r => !r.cached && !(r.src ?? "").includes("sw")), ...swl.filter(r => r.src === "sw-fetch")];
      const failed = [...list.filter(r => r.failed && !r.canceled), ...swl.filter(r => r.failed)].map(r => `${requestPath(r.url)}:${r.failed}`);
      const errors = [...list, ...swl].filter(r => r.status >= 400);
      // This standing chat has no plan document. Keep that known 404 in the evidence.
      const expectedPlan = `/api/issues/${encodeURIComponent(ISSUE)}/documents/plan`;
      const invalidReasons = [];
      if (!artifactOk) invalidReasons.push("wrongArtifact");
      if (docT0 == null) invalidReasons.push("missingNavigation");
      if (c.aVis == null) invalidReasons.push("missingSeen");
      if (c.bVis == null) invalidReasons.push("missingNewRow");
      if (c.wsOpenTs == null) invalidReasons.push("socket");
      if (c.input == null) invalidReasons.push("composer");
      if (failed.length) invalidReasons.push("failedRequest");
      if (errors.some(r => r.method !== "GET" || r.status !== 404 || requestPath(r.url) !== expectedPlan)) invalidReasons.push("httpError");
      const valid = invalidReasons.length === 0;
      const out = { variant: v.name, servedEntry, servedHtmlSha256, expectedHtmlSha256: v.sha256, artifactOk,
        kind, round, italic, phone: PHONE, cpu: CPU, latencyMs: LAT, downBps: DOWN,
        seen: c.aVis == null ? null : Math.round(c.aVis), wsOpen, fresh: fresh == null ? null : Math.round(fresh),
        valid, invalidReasons, ready: valid ? Math.round(Math.max(c.input, fresh)) : null,
        requests: list.length, wireKB: Math.round(wire.reduce((a, r) => a + (r.bytes || 0), 0) / 1024),
        fontKB: Math.round(wire.filter(r => /\.woff2?$/.test(r.url)).reduce((a, r) => a + (r.bytes || 0), 0) / 1024),
        fonts: [...list, ...swl].filter(r => /\.woff2?$/.test(r.url)).map(r => `${requestPath(r.url)}:${r.src ?? "net"}:${Math.round(r.bytes / 1024)}K@${ms(r.t0)}-${ms(r.tEnd)}`),
        failed, httpErrors: errors.map(r => `${requestPath(r.url)}:${r.status}`),
        unfinished: [...list, ...swl].filter(r => r.tEnd == null && !r.failed && !r.cached).length, ...ital };
      console.log(JSON.stringify(out)); samples.push(out);
      if (REQLOG) withSetting("REQUEST_LOG", () => {
        const requests = [...list, ...swl].map(r => ({
          path: requestPath(r.url), type: r.type ?? "sw-fetch", status: r.status, src: r.src,
          bytes: r.bytes, startMs: ms(r.t0), endMs: ms(r.tEnd), failed: r.failed ?? null,
        }));
        writeFileSync(join(REQLOG, `${v.name}-${kind}-r${round}.json`), JSON.stringify(requests, null, 1));
      });
      lastB = B;
      if (b === keep && c.bVis != null) displayed.set(v.name, B);
      if (b !== keep) await b.close();
      await sleep(1000);
    }
    if (keep) await keep.close();
  }
}

// Paired summary against the first variant: per kind, each other variant's Ready minus the first one's, per round.
const base = variants[0].name;
for (const v of variants.slice(1)) for (const kind of kinds) {
  const d = [];
  for (let round = 1; round <= rounds; round++) {
    const a = samples.find(s => s.variant === base && s.kind === kind && s.round === round);
    const b = samples.find(s => s.variant === v.name && s.kind === kind && s.round === round);
    if (a?.valid && b?.valid) d.push(b.ready - a.ready);
  }
  const sorted = [...d].sort((x, y) => x - y);
  const middle = Math.floor(sorted.length / 2);
  const medianMs = sorted.length === 0 ? null : sorted.length % 2 === 1
    ? sorted[middle] : (sorted[middle - 1] + sorted[middle]) / 2;
  console.error(JSON.stringify({ compare: `${v.name} - ${base}`, kind, readyDeltaMs: d, medianMs,
    faster: d.filter(x => x < 0).length, pairs: d.length }));
}
const invalid = samples.filter(s => !s.valid);
const invalidByReason = {};
for (const s of invalid) for (const reason of s.invalidReasons) invalidByReason[reason] = (invalidByReason[reason] ?? 0) + 1;
console.error(JSON.stringify({ opens: samples.length, invalid: invalid.length, invalidByReason }));
if (invalid.length) process.exitCode = 1;
