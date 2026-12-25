// node drive.mjs <repo> <port> <later 1|0> <out> [pauseMs]
import { spawn, spawnSync } from "node:child_process";
import { createServer } from "node:http";
import { createRequire } from "node:module";
import fs from "node:fs"; import path from "node:path"; import os from "node:os";
const [repo, port, later, out, pause = "0"] = process.argv.slice(2); // browser journey: node journey.mjs <repo> <port> 0 <out>
const base = `http://127.0.0.1:${port}`, here = path.dirname(new URL(import.meta.url).pathname);
const dir = fs.mkdtempSync(path.join(os.tmpdir(), "race-")), home = path.join(dir, "home");
fs.mkdirSync(path.join(dir, "codex-home"), { recursive: true }); fs.mkdirSync(out, { recursive: true });
const cmd = path.join(dir, "codex");
fs.writeFileSync(cmd, `#!/bin/sh\nSEQ_DIR='${dir}' SEQ_CARD_WHILE='${process.env.SEQ_CARD_WHILE ?? ""}' SEQ_LOOKUP='http://127.0.0.1:${+port + 1000}/' exec '${process.execPath}' '${here}/seq-codex.mjs' "$@"\n`, { mode: 0o755 });
const env = { PATH: process.env.PATH, HOME: dir, LANG: "C.UTF-8", TMPDIR: dir, NODE_ENV: "test", PORT: port, PAPERCLIP_HOME: home, PAPERCLIP_INSTANCE_ID: "race",
  PAPERCLIP_CONFIG: path.join(home, "instances/race/config.json"), PAPERCLIP_E2E_BUILD_UI: "0", PAPERCLIP_UI_DEV_MIDDLEWARE: "false", PAPERCLIP_OPEN_ON_LISTEN: "false",
  PAPERCLIP_API_URL: base, PAPERCLIP_BIND: "loopback", PAPERCLIP_DEPLOYMENT_MODE: "authenticated", PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", PAPERCLIP_PUBLIC_URL: base,
  BETTER_AUTH_SECRET: "test-only-secret-test-only-secret-1234", PAPERCLIP_AGENT_JWT_SECRET: "test-only-jwt-secret-00000000000000000", PAPERCLIP_DECISION_SIGNING_SECRET: "test-only-decision-secret-000000000000",
  PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: "test-only-tool-secret-0000000000000000", PAPERCLIP_TELEMETRY_DISABLED: "1", DO_NOT_TRACK: "1", CARGO_HOME: "/usr/local/cargo", RUSTUP_HOME: process.env.RUSTUP_HOME ?? "/usr/local/rustup",
  PAPERCLIP_STOP_CODEX_COMMAND: cmd, CODEX_HOME: path.join(dir, "codex-home"), OPENAI_API_KEY: "fixture-key", RACE_TRACE: process.env.RACE_TRACE ?? "", RACE_PAUSE: process.env.RACE_PAUSE ?? "", RACE_LATE: process.env.RACE_LATE ?? "", RACE_FIX: process.env.RACE_FIX ?? "" };
const peers = +(process.env.RACE_PEERS ?? 0);
if (peers) Object.assign(env, { PAPERCLIP_CROSS_PROCESS_WORK: "true", ...(process.env.RACE_API === "1" ? { PAPERCLIP_SERVER_ROLE: "api" } : {}) });
const kids = [];
const slog = fs.openSync(path.join(out, "server.log"), "w");
const server = spawn("node", [...(peers ? ["--import", path.join(here, "seq-endpoint.mjs")] : []), "--import", "./cli/node_modules/tsx/dist/loader.mjs", "--import", "./tests/e2e/fixtures/composer-stop-codex-loader.mjs", "tests/e2e/start-e2e-server.ts"],
  { cwd: repo, env, stdio: ["ignore", slog, slog], detached: true });
// Port for Postgres is picked by the harness, so the direct endpoint list is written by a tiny preload that reads DATABASE_URL.
let cookie = "", chatId = "", lookupServer, browser;
const sleep = ms => new Promise(r => setTimeout(r, ms));
const api = async (method, url, body, okOnly = true) => {
  const r = await fetch(base + url, { method, headers: { origin: base, cookie, ...(body ? { "content-type": "application/json" } : {}) }, body: body ? JSON.stringify(body) : undefined });
  const set = r.headers.getSetCookie?.() ?? []; if (set.length) cookie = set.map(c => c.split(";")[0]).join("; ");
  const t = await r.text(); if (okOnly && !r.ok) throw new Error(`${method} ${url} ${r.status} ${t.slice(0, 600)}`);
  try { return JSON.parse(t); } catch { return t; }
};
const until = async (what, f, ms = 90_000) => { const end = Date.now() + ms; for (;;) { const v = await f().catch(e => { if (Date.now() > end) throw e; return null; }); if (v) return v;
  if (Date.now() > end) throw new Error(`timeout: ${what}`); await sleep(150); } };
let sql;
try {
  await until("health", async () => (await fetch(`${base}/api/health`)).ok, 240_000);
  const dbUrl = JSON.parse(fs.readFileSync(env.PAPERCLIP_CONFIG)).database.connectionString;
  for (let i = 1; i <= peers; i++) {
    const l = fs.openSync(path.join(out, `peer${i}.log`), "w"), p = String(+port + i * 10);
    const e = { ...env, PORT: p, DATABASE_URL: dbUrl, PAPERCLIP_API_URL: `http://127.0.0.1:${p}`, PAPERCLIP_SERVER_ROLE: "controller", PAPERCLIP_CROSS_PROCESS_DIRECT_DATABASE_ENDPOINTS: new URL(dbUrl).host,
      PAPERCLIP_STORAGE_LOCAL_DIR: path.join(home, "instances/race/data/storage"), PAPERCLIP_SECRETS_MASTER_KEY_FILE: path.join(home, "instances/race/secrets/master.key"), PAPERCLIP_DB_BACKUP_ENABLED: "false" };
    kids.push(spawn("node", ["--import", "./cli/node_modules/tsx/dist/loader.mjs", "--import", "./tests/e2e/fixtures/composer-stop-codex-loader.mjs", "server/src/index.ts"], { cwd: repo, env: e, stdio: ["ignore", l, l], detached: true }));
    await until(`peer ${i}`, async () => (await fetch(`http://127.0.0.1:${p}/api/health`)).ok, 120_000);
  }
  await api("POST", "/api/auth/sign-up/email", { name: "Test Person", email: "person@example.test", password: "test-only-pass-1" });
  await api("POST", "/api/bootstrap/claim", {});
  await api("PATCH", "/api/instance/settings/experimental", { enableAgentChat: true, enableClassicTaskInterface: false, enableNativeRunner: true });
  const company = await api("POST", "/api/companies", { name: "Race test" });
  const { default: postgres } = await import(createRequire(path.join(repo, "packages/db/package.json")).resolve("postgres"));
  sql = postgres(JSON.parse(fs.readFileSync(env.PAPERCLIP_CONFIG)).database.connectionString, { max: 2 });
  if (+pause) { // a slow save of the agent's reply, in the TEST database only
    await sql.unsafe(`create function slow_reply() returns trigger language plpgsql as $$ begin if new.author_agent_id is not null and new.created_by_run_id is not null then perform pg_sleep(${+pause / 1000}); new.created_at := clock_timestamp(); end if; return new; end $$;
      create trigger slow_reply before insert on issue_comments for each row execute function slow_reply();`);
  }
  const comments = async () => { const l = await api("GET", `/api/issues/${chatId}/comments`); return Array.isArray(l) ? l : l.comments ?? l.items; };
  const NAMES = ["ONE", "TWO", "THREE", "FOUR", "FIVE", "SIX"], nameOf = c => NAMES.find(n => c.body.startsWith(n + ":")) ?? (/Blue/.test(c.body) ? "CARD" : `other(${c.body.slice(0, 40)})`);
  const runs = () => sql`select id, status, error, created_at, finished_at, result_json, context_snapshot from heartbeat_runs where context_snapshot->>'issueId' = ${chatId} order by created_at`;
  const openedBy = async r => { const c = r.context_snapshot, ids = c.wakeCommentIds?.length ? c.wakeCommentIds : c.wakeCommentId ? [c.wakeCommentId] : [];
    const l = ids.length ? await comments() : []; const names = ids.map(i => l.find(x => x.id === i)).filter(Boolean).map(nameOf); if (c.interactionId && !names.includes("CARD")) names.push("CARD"); return names; };
  const cards = async () => { const l = await api("GET", `/api/issues/${chatId}/interactions`); return Array.isArray(l) ? l : l.interactions ?? l.items ?? []; };
  lookupServer = createServer(async (q, a) => { const u = new URL(q.url, "http://x"); let v = {};
    try { if (u.pathname === "/comment") { const t = u.searchParams.get("text") ?? ""; const c = (await comments()).filter(c => !c.authorAgentId && t.includes(c.body.split("\n")[0])).at(-1); v = c ? { id: c.id, name: nameOf(c) } : {}; }
      if (u.pathname === "/opening") { const r = (await runs()).filter(r => r.status === "running").at(-1); v = r ? { run: r.id, names: await openedBy(r), reason: r.context_snapshot.wakeReason } : {}; }
      if (u.pathname === "/chat") v = { chat: chatId };
      if (u.pathname === "/card") v = { answered: (await cards()).some(c => c.status === "answered") }; } catch (e) { v = { error: String(e) }; }
    a.setHeader("content-type", "application/json"); a.end(JSON.stringify(v)); });
  await new Promise(r => lookupServer.listen(+port + 1000, "127.0.0.1", r));
  const { chromium } = createRequire(path.join(repo, "package.json"))("@playwright/test");
  browser = await chromium.launch({ executablePath: "/usr/bin/google-chrome" });
  const reports = []; let round = 0;
  for (const [device, viewport] of [["desktop", { width: 1280, height: 900 }], ["phone", { width: 390, height: 844 }]].filter(([d]) => !process.env.SEQ_DEVICE || d === process.env.SEQ_DEVICE)) {
    const context = await browser.newContext({ viewport, baseURL: base, hasTouch: device === "phone", isMobile: device === "phone", recordVideo: { dir: path.join(out, "video-" + device), size: viewport } });
    const page = await context.newPage();
    await page.addInitScript(names => { // every frame: a message that stands below the answer that names it, or both in the box and in the chat
      const seen = window.__below = {}; let last = performance.now();
      const tick = now => { const h = document.querySelector('[data-testid="task-chat-history-content"]');
        if (h) { const w = document.createTreeWalker(h, NodeFilter.SHOW_TEXT), at = {}, ans = {}; let i = 0;
          for (let n = w.nextNode(); n; n = w.nextNode()) { i++; const t = n.textContent ?? "", el = n.parentElement; if (!el || el.closest('[contenteditable="true"]') || !el.getClientRects().length) continue;
            const y = el.getBoundingClientRect().top; for (const k of names) { if (t.startsWith(k + ":")) at[k] = y; } if (t.startsWith("Answer for ")) for (const k of names) if (new RegExp("\\b" + k + "\\b").test(t)) ans[k] ??= y; }
          for (const k of names) if (at[k] != null && ans[k] != null && at[k] > ans[k]) seen[k] = (seen[k] ?? 0) + (now - last); }
        last = now; requestAnimationFrame(tick); }; requestAnimationFrame(tick); }, NAMES);
    await page.goto("/auth");
    await page.locator('input[type="email"]').fill("person@example.test"); await page.locator('input[type="password"]').fill("test-only-pass-1");
    await Promise.all([page.waitForResponse(r => r.url().includes("/api/auth/sign-in/email") && r.ok()), page.locator('input[type="password"]').press("Enter")]);
    for (let n = 1; n <= +(process.env.RACE_ROUNDS ?? 3); n++) {
      round++; const shot = name => page.screenshot({ path: path.join(out, `${device}-round${n}-${name}.png`), animations: "disabled" });
      const agent = await api("POST", `/api/companies/${company.id}/agents`, { name: `Test agent ${round}`, role: "engineer", adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini", lifecycleMode: "per_turn" }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } });
      console.log("LIFECYCLE", JSON.stringify((await sql`select adapter_config from agents where id = ${agent.id}`)[0]));
      const chat = await api("POST", `/api/companies/${company.id}/chats/${agent.id}`, {}); chatId = chat.id;
      await page.goto(`/${company.issuePrefix}/chats/${agent.id}`);
      const editor = () => page.getByRole("textbox", { name: "editable markdown" }).last();
      const say = async text => { await editor().fill(text); await editor().press("Enter"); return (await until(`saved ${text.slice(0, 5)}`, async () => (await comments()).find(c => !c.authorAgentId && c.body === text))).id; };
      const working = async k => until(`a turn works (${k})`, async () => { const r = (await runs()).at(-1); if (!r || r.status !== "running") return null;
        const [e] = await sql`select 1 from heartbeat_run_events where run_id = ${r.id} and payload::text like '%Working on it.%' limit 1`; return e ? r : null; }, 180_000);
      const answers = async () => (await comments()).filter(c => c.authorAgentId && c.body.startsWith("Answer for"));
      const answerCard = async () => { const blue = page.getByRole("radio", { name: /Blue/ }).or(page.getByRole("button", { name: /^Blue/ })).first();
        if (!(await blue.waitFor({ timeout: 4_000 }).then(() => true, () => false))) { folded = true; await page.getByText("Answer here").last().click({ timeout: 20_000 }).catch(() => page.getByTestId("task-chat-unanswered-question").last().click()); }
        await page.getByRole("radio", { name: /Blue/ }).or(page.getByRole("button", { name: /^Blue/ })).first().click({ timeout: 60_000 }); await shot("card-chosen");
        await page.getByRole("button", { name: "Submit answers" }).last().click({ timeout: 20_000 });
        await until("card answered", async () => (await cards()).some(c => c.status === "answered"), 20_000); await sleep(700); boxAfterCard = await page.getByTestId("task-chat-queued-messages").allInnerTexts(); await shot("after-card-answer"); };
      let trouble = null, boxAfterCard = null, cutOff = false, folded = false;
      try {
        await say("ONE: where do the beans go?"); await working("ONE");
        for (const t of ["TWO: and the peas?", "THREE: and the leeks?", "FOUR: and when do I water?"]) { await say(t); await sleep(700); }
        await until("card up", async () => (await cards()).length, 60_000); await sleep(400); await shot("card-up");
        if (process.env.SEQ_CARD_WHILE === "first") { await answerCard(); await until("first answer", async () => (await answers()).length, 90_000); }
        else { // as the person did: his answer to the card comes during the next reply
          cutOff = !(await until("first answer", async () => (await answers()).length, 25_000).catch(() => false)); if (cutOff) await shot("no-answer-after-card");
          if (cutOff) { await answerCard(); await until("answer after the card", async () => (await answers()).length, 60_000).catch(() => {}); await say("FIVE: and the gate?"); }
          else { await say("FIVE: and the gate?"); await working("FIVE"); await sleep(1200); await answerCard(); } }
      } catch (e) { trouble = String(e).slice(0, 400); await shot("trouble").catch(() => {}); }
      let quiet = 0;
      await until("quiet", async () => { const live = (await runs()).filter(r => ["queued", "running", "scheduled_retry"].includes(r.status)).length;
        const [{ n }] = await sql`select count(*)::int n from agent_wakeup_requests where payload->>'issueId' = ${chatId} and status in ('queued','claimed','deferred_issue_execution')`;
        quiet = live + n === 0 ? quiet + 1 : 0; return quiet > 25; }, 180_000).catch(e => { trouble = `${trouble ?? ""} ${e}`; });
      await sleep(1000);
      const order = () => page.evaluate(() => { const h = document.querySelector('[data-testid="task-chat-history-content"]'); const w = document.createTreeWalker(h, NodeFilter.SHOW_TEXT), r = [];
        for (let n = w.nextNode(); n; n = w.nextNode()) { const t = (n.textContent ?? "").trim(); if (n.parentElement?.getClientRects().length && /^(ONE|TWO|THREE|FOUR|FIVE):|^Answer for|Blue|^Waiting for/.test(t)) r.push(t.slice(0, 70)); } return r; });
      const live = await order(), below = await page.evaluate(() => window.__below), box = await page.getByTestId("task-chat-queued-messages").allInnerTexts();
      await shot("end-live"); await page.reload(); await page.getByText(/^Answer for/).first().waitFor({ timeout: 20_000 }).catch(() => {}); await page.evaluate(() => document.fonts.ready); await sleep(800);
      const reloaded = await order(); await shot("end-reloaded");
      const said = (await answers()).sort((a, b) => a.createdAt.localeCompare(b.createdAt)).map(a => a.body), all = await runs();
      const want = process.env.SEQ_CARD_WHILE === "first" ? ["ONE", "TWO", "THREE", "FOUR", "CARD"] : ["ONE", "TWO", "THREE", "FOUR", "FIVE", "CARD"];
      const words = said.map(s => s.match(/\b(ONE|TWO|THREE|FOUR|FIVE|CARD)\b/g) ?? []), flat = words.flat();
      const times = Object.fromEntries(want.map(k => [k, flat.filter(x => x === k).length]));
      const placed = list => want.filter(k => k !== "CARD").every(k => { const m = list.findIndex(t => t.startsWith(k + ":")), a = list.findIndex(t => t.startsWith("Answer for") && new RegExp(`\\b${k}\\b`).test(t)); return m >= 0 && a > m; });
      const report = { commit: fs.readFileSync(path.join(repo, ".race-commit"), "utf8").trim(), device, round: n, trouble, said, times, onceEach: want.every(k => times[k] === 1), inOrder: JSON.stringify(flat) === JSON.stringify([...flat].sort((a, b) => want.indexOf(a) - want.indexOf(b))),
        aboveLive: placed(live), aboveReloaded: placed(reloaded), belowMs: Object.fromEntries(Object.entries(below ?? {}).map(([k, v]) => [k, Math.round(v)])), boxAtEnd: box, cutOff, folded, boxAfterCard, live, reloaded, card: (await cards()).map(c => c.status),
        runs: await Promise.all(all.map(async r => ({ id: r.id, status: r.status, opened: await openedBy(r), givenBack: Object.keys(r.result_json?.steeredWakeReleases ?? {}).length }))) };
      report.pass = !trouble && !cutOff && report.onceEach && report.inOrder && report.aboveLive && report.aboveReloaded && !box.length && !Object.keys(report.belowMs).length;
      reports.push(report); fs.writeFileSync(path.join(out, "report.json"), JSON.stringify(reports, null, 1));
      console.log(device, n, report.pass ? "PASS" : "FAIL", JSON.stringify({ cutOff, folded, said, trouble, below: report.belowMs, aboveLive: report.aboveLive, aboveReloaded: report.aboveReloaded, box, boxAfterCard, runs: report.runs.map(r => `${r.status}:${r.opened.join("+")}${r.givenBack ? ` gave back ${r.givenBack}` : ""}`) }));
    }
    await context.close();
  }
} catch (e) { console.log("FAILED", e.stack); process.exitCode = 1; }
finally {
  await browser?.close().catch(() => {});
  await sql?.end({ timeout: 1 }).catch(() => {}); lookupServer?.close();
  try { fs.copyFileSync(path.join(dir, "provider.log"), path.join(out, "provider.log")); } catch {}
  for (const k of kids) { try { process.kill(k.pid, "SIGTERM"); } catch {} }
  await Promise.all(kids.map(k => new Promise(r => { const t = setTimeout(r, 15_000); k.once("exit", () => { clearTimeout(t); r(); }); })));
  for (const k of kids) { try { process.kill(-k.pid, "SIGKILL"); } catch {} }
  try { process.kill(server.pid, "SIGTERM"); } catch {}
  await new Promise(r => { const t = setTimeout(r, 20_000); server.once("exit", () => { clearTimeout(t); r(); }); });
  try { process.kill(-server.pid, "SIGKILL"); } catch {}
  spawnSync('sh', ['-c', `chmod -R u+rwX '${dir}'; rm -rf '${dir}'`]);
}
process.exit();
