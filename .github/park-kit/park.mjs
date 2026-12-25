// node park.mjs TREE PORT OUT : tasks with and without an open question card are stopped, blocked or put into the backlog; then the person writes. Heard? After how long? If never: 'In progress', then one more message.
import { spawn } from "node:child_process"; import { randomUUID } from "node:crypto"; import fs from "node:fs"; import path from "node:path"; import os from "node:os";
const [tree, port, out] = process.argv.slice(2), here = path.dirname(new URL(import.meta.url).pathname), dir = fs.mkdtempSync(path.join(os.tmpdir(), "park-")), home = path.join(dir, "home"), WAIT = +(process.env.WAIT ?? 600) * 1000, COPIES = +(process.env.COPIES ?? 3), P = +port + 5, base = `http://127.0.0.1:${P}`;
fs.mkdirSync(path.join(dir, "codex-home"), { recursive: true }); fs.mkdirSync(out, { recursive: true }); const cmd = path.join(dir, "codex"); fs.writeFileSync(path.join(dir, "provider.log"), "");
fs.writeFileSync(cmd, `#!/bin/sh\nSTEP_DIR='${dir}' exec '${process.execPath}' '${here}/codex.mjs' "$@"\n`, { mode: 0o755 });
const env = { PATH: process.env.PATH, HOME: dir, LANG: "C.UTF-8", TMPDIR: dir, NODE_ENV: "test", PAPERCLIP_HOME: home, PAPERCLIP_INSTANCE_ID: "race", PAPERCLIP_CONFIG: path.join(home, "instances/race/config.json"), PAPERCLIP_E2E_BUILD_UI: "0", PAPERCLIP_UI_DEV_MIDDLEWARE: "false", PAPERCLIP_OPEN_ON_LISTEN: "false", PAPERCLIP_BIND: "loopback",
  PAPERCLIP_DEPLOYMENT_MODE: "authenticated", PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", PAPERCLIP_PUBLIC_URL: base, BETTER_AUTH_SECRET: "test-only-secret-test-only-secret-1234", PAPERCLIP_AGENT_JWT_SECRET: "test-only-jwt-secret-00000000000000000", PAPERCLIP_DECISION_SIGNING_SECRET: "test-only-decision-secret-000000000000", PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: "test-only-tool-secret-0000000000000000",
  PAPERCLIP_TELEMETRY_DISABLED: "1", DO_NOT_TRACK: "1", CARGO_HOME: "/usr/local/cargo", RUSTUP_HOME: process.env.RUSTUP_HOME ?? "/usr/local/rustup", PAPERCLIP_STOP_CODEX_COMMAND: cmd, CODEX_HOME: path.join(dir, "codex-home"), OPENAI_API_KEY: "fixture-key", PAPERCLIP_CROSS_PROCESS_WORK: "true" };
const sleep = ms => new Promise(r => setTimeout(r, ms)), until = async (what, f, ms = 90_000) => { const end = Date.now() + ms; for (;;) { const v = await f().catch(() => null); if (v) return v; if (Date.now() > end) throw new Error(`timeout: ${what}`); await sleep(300); } };
const all = new Set(), start = (name, args, extra) => { const l = fs.openSync(path.join(out, `${name}.log`), "a"), k = spawn("node", args, { cwd: tree, env: { ...env, ...extra }, stdio: ["ignore", l, l], detached: true }); all.add(k); return k; };
const tsx = ["--import", "./cli/node_modules/tsx/dist/loader.mjs", "--import", "./tests/e2e/fixtures/composer-stop-codex-loader.mjs"], health = p => until(`health ${p}`, async () => (await fetch(`http://127.0.0.1:${p}/api/health`)).ok, 240_000);
let cookie = "";
const api = async (method, url, body) => { const r = await fetch(base + url, { method, headers: { origin: base, cookie, ...(body ? { "content-type": "application/json" } : {}) }, body: body ? JSON.stringify(body) : undefined }); const set = r.headers.getSetCookie?.() ?? []; if (set.length) cookie = set.map(c => c.split(";")[0]).join("; ");
  const t = await r.text(); if (!r.ok) throw new Error(`${method} ${url} ${r.status} ${t.slice(0, 300)}`); try { return JSON.parse(t); } catch { return t; } };
const turns = () => fs.readFileSync(path.join(dir, "provider.log"), "utf8").split("\n").filter(Boolean).map(l => JSON.parse(l)).filter(l => l.all), tookIn = mark => turns().find(l => l.all.includes(mark));
const lines = [], say = l => { lines.push(l); console.log(l); };
try {
  start("database", ["--import", path.join(here, "endpoint.mjs"), ...tsx, "tests/e2e/start-e2e-server.ts"], { PORT: port, PAPERCLIP_API_URL: `http://127.0.0.1:${port}`, PAPERCLIP_SERVER_ROLE: "api" }); await health(port);
  const url = JSON.parse(fs.readFileSync(env.PAPERCLIP_CONFIG)).database.connectionString;
  for (const [n, p, role] of [["page", P, "api"], ["c1", +port + 10, "controller"], ["c2", +port + 20, "controller"], ["c3", +port + 30, "controller"]]) { start(n, [...tsx, "server/src/index.ts"], { PORT: String(p), DATABASE_URL: url, PAPERCLIP_API_URL: `http://127.0.0.1:${p}`, PAPERCLIP_SERVER_ROLE: role, PAPERCLIP_CROSS_PROCESS_DIRECT_DATABASE_ENDPOINTS: new URL(url).host,
    PAPERCLIP_STORAGE_LOCAL_DIR: path.join(home, "instances/race/data/storage"), PAPERCLIP_SECRETS_MASTER_KEY_FILE: path.join(home, "instances/race/secrets/master.key"), PAPERCLIP_DB_BACKUP_ENABLED: "false" }); await health(p); }
  await api("POST", "/api/auth/sign-up/email", { name: "Test Person", email: "person@example.test", password: "test-only-pass-1" }); await api("POST", "/api/bootstrap/claim", {});
  await api("PATCH", "/api/instance/settings/experimental", { enableAgentChat: true, enableClassicTaskInterface: false, enableNativeRunner: true }); const company = await api("POST", "/api/companies", { name: "Park test" });
  const task = async (card, park, i, act = "message") => { const key = `${card ? "CARD" : "BARE"}${park.toUpperCase()}${act === "message" ? "" : act.toUpperCase()}${i}`, note = [], where = `PARK ${card ? "open card" : "no card"}, ${park}${act === "message" ? "" : `, ${{ press: "the card is pressed", progress: "In progress first, then the card is pressed", busy: "TASK: a later turn works, then the card is pressed", busychat: "CHAT: a later turn works, then the card is pressed", starting: "TASK: a message, and at once the card is pressed", startingchat: "CHAT: a message, and at once the card is pressed" }[act]}`}`; let no = 0;
    try {
      const agent = await api("POST", `/api/companies/${company.id}/agents`, { name: `Agent ${key}`, role: "engineer", adapterType: "paperclip_runner", adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini", ...(process.env.LIFE ? { lifecycleMode: process.env.LIFE } : {}) }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } });
      const first = `MARK-${key}-0`, issue = act.endsWith("chat") ? { id: (await api("POST", `/api/companies/${company.id}/chats/${agent.id}`, {})).id } : await api("POST", `/api/companies/${company.id}/issues`, { title: `Task ${key}`, description: `${first}${card ? " PUT UP A CARD" : ""}`, status: "todo", assigneeAgentId: agent.id }); if (act.endsWith("chat")) await api("POST", `/api/issues/${issue.id}/comments`, { body: `${first} PUT UP A CARD`, clientRequestId: randomUUID() });
      const status = async () => (await api("GET", `/api/issues/${issue.id}`)).status, live = async () => { const l = await api("GET", `/api/issues/${issue.id}/live-runs`); return Array.isArray(l) ? l : l.runs ?? []; };
      const write = async text => { const mark = `MARK-${key}-${++no}`, now = await status(); await api("POST", `/api/issues/${issue.id}/comments`, { body: `${mark} ${text}`.trim(), clientRequestId: randomUUID(), ...(["done", "cancelled", "blocked"].includes(now) ? { reopen: true } : {}) }); return mark; };
      const cards = async () => { const l = await api("GET", `/api/issues/${issue.id}/interactions`); return (Array.isArray(l) ? l : l.interactions ?? l.items ?? []).map(x => x.status).join("+") || "none"; };
      const quiet = () => until("rest", async () => !(await live()).length, 90_000);
      await until("the first turn", async () => tookIn(first), 120_000); await sleep(2500); await quiet(); await sleep(1500);
      if (park === "stop") { const slow = await write("SLOWLY"); await until("the slow turn", async () => tookIn(slow), 90_000); await sleep(1000); const [run] = await live(); await api("POST", `/api/heartbeat-runs/${run.id}/cancel`, {}); await quiet(); }
      if (park === "blocked") await api("PATCH", `/api/issues/${issue.id}`, { status: "blocked", unblockDescriptor: { owner: "board", action: "Buy the seeds." } });
      if (park === "backlog") await api("PATCH", `/api/issues/${issue.id}`, { status: "backlog" });
      await sleep(3000); note.push(`before: ${await status()}, card ${await cards()}`);
      if (act !== "message") {
        if (act === "progress") { await api("PATCH", `/api/issues/${issue.id}`, { status: "in_progress" }); await sleep(4000); }
        if (act.startsWith("starting")) { const next = await write("and the next thing"); await sleep((i - 1) * 1200); note.push(`pressed ${((i - 1) * 1.2).toFixed(1)} s after the message, its turn ${tookIn(next) ? "had begun" : "had not begun yet"}`); }
        if (act.startsWith("busy")) { const slow = await write("SLOWLY"); await until("the later turn", async () => tookIn(slow), 90_000); await sleep(3000); note.push(`cards when the later turn works: ${await cards()}`); }
        const l = await api("GET", `/api/issues/${issue.id}/interactions`), open = (Array.isArray(l) ? l : l.interactions ?? l.items ?? []).find(x => x.status === "pending"), pressed = Date.now();
        await api("POST", `/api/issues/${issue.id}/interactions/${open.id}/respond`, { answers: [{ questionId: "q1", optionIds: ["blue"] }] });
        const mine = () => turns().find(l => l.at >= pressed && l.blue && l.all.some(m => m.includes(key))) ?? turns().find(l => l.at >= pressed && l.blue && l.thread === turns().find(x => x.all.includes(first))?.thread);
        let one = await until("heard", async () => mine(), WAIT).catch(() => null); if (one) note.push(`HEARD after ${Math.round((one.at - pressed) / 1000)} s${one.opened === "steer" ? " (into the running turn)" : ""}`);
        else { note.push(`NOT HEARD in ${WAIT / 1000} s (task ${await status()}, card ${await cards()}, runs ${(await live()).map(r => r.status).join("+") || "none"})`);
          await api("PATCH", `/api/issues/${issue.id}`, { status: "in_progress" }); one = await until("heard", async () => mine(), 90_000).catch(() => null); note.push(one ? "HEARD after 'In progress'" : "not after 'In progress' (90 s)");
          if (!one) { const second = await write("Please go on."), next = await until("heard", async () => tookIn(second), 90_000).catch(() => null); note.push(next ? `a message is heard, the answer ${next.blue ? "with it" : "NOT with it"}` : "a message isn't heard either (90 s)"); } }
        await sleep(2000); note.push(`after: ${await status()}, card ${await cards()}`); say(`${where}: ${note.join("; ")}`); return;
      }
      const sent = Date.now(), mark = await write("Blue, please."); let got = await until("heard", async () => tookIn(mark), WAIT).catch(() => null);
      if (got) note.push(`HEARD after ${Math.round((got.at - sent) / 1000)} s`);
      else { note.push(`NOT HEARD in ${WAIT / 1000} s (task ${await status()}, card ${await cards()}, runs ${(await live()).map(r => r.status).join("+") || "none"})`);
        const l = await api("GET", `/api/issues/${issue.id}/runs`).catch(() => []), last = (Array.isArray(l) ? l : l.runs ?? l.items ?? [])[0]; note.push(`last run ${last?.status} ${last?.errorCode ?? ""} ${String(last?.error ?? "").slice(0, 120)}`);
        await api("PATCH", `/api/issues/${issue.id}`, { status: "in_progress" }); got = await until("heard", async () => tookIn(mark), 90_000).catch(() => null); note.push(got ? "HEARD after 'In progress'" : "not after 'In progress' (90 s)");
        const second = await write("Please go on."), next = await until("heard", async () => tookIn(second), 90_000).catch(() => null); note.push(next ? `the second message is heard, the first ${next.all.includes(mark) ? "with it" : "NOT with it"}` : "the second message isn't heard either (90 s)"); }
      await sleep(2000); note.push(`after: ${await status()}, card ${await cards()}`);
    } catch (e) { note.push(`*** ${String(e.message).slice(0, 260)}`); }
    say(`${where}: ${note.join("; ")}`); };
  const jobs = [], acts = (process.env.ACTS ?? "message").split(","); for (const act of acts) for (const card of act === "message" ? [true, false] : [true]) for (const park of /^(busy|starting)/.test(act) ? ["none"] : act === "progress" ? ["stop", "blocked", "backlog"] : ["none", "stop", "blocked", "backlog"]) for (let i = 1; i <= COPIES; i++) jobs.push([card, park, i, act]);
  await Promise.all(jobs.map(async (j, n) => { await sleep(n * 1500); await task(...j); }));
  console.log(`PARK DONE ${lines.length} heard ${lines.filter(l => / HEARD after \d/.test(l)).length} not ${lines.filter(l => /NOT HEARD/.test(l)).length} broken ${lines.filter(l => /\*\*\*/.test(l)).length}`);
} catch (e) { console.log("PARK BROKEN", e.stack?.slice(0, 700)); } finally { for (const k of all) try { process.kill(-k.pid, "SIGKILL"); } catch { /* gone */ } }
process.exit(0);
