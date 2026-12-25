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
  const IDLE = +(process.env.IDLE ?? 20) * 1000, CHATS = +(process.env.CHATS ?? 24), TIMES = +(process.env.TIMES ?? 6); let heardNo = 0, late = 0, fresh = 0, missed = 0; const secs = [];
  const chat = async n => { const key = `EDGE${n}`, back = n % 3 === 2; let no = 0; await sleep(n * 900);
    try {
      const agent = await api("POST", `/api/companies/${company.id}/agents`, { name: `Agent ${key}`, role: "engineer", adapterType: "paperclip_runner", adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini", lifecycleMode: "warm", idleTimeoutMs: IDLE }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } });
      // Two of three are chats with a person, the third is a task that is put into the backlog before each message.
      const id = back ? (await api("POST", `/api/companies/${company.id}/issues`, { title: `Task ${key}`, description: `MARK-${key}-0`, status: "todo", assigneeAgentId: agent.id })).id : (await api("POST", `/api/companies/${company.id}/chats/${agent.id}`, {})).id;
      const status = async () => (await api("GET", `/api/issues/${id}`)).status, live = async () => { const l = await api("GET", `/api/issues/${id}/live-runs`); return (Array.isArray(l) ? l : l.runs ?? []).length; };
      const write = async () => { const mark = `MARK-${key}-${++no}`; await api("POST", `/api/issues/${id}/comments`, { body: mark, clientRequestId: randomUUID() }); return mark; };
      let last = await until("the first turn", async () => tookIn(back ? `MARK-${key}-0` : (no ? `MARK-${key}-1` : await write())), 120_000);
      for (let i = 0; i < TIMES; i++) {
        await until("rest", async () => !(await live()), 90_000); const off = ((n * 7 + i * 11) % 41) / 41 * 8000 - 4000; // from 4 s before the closing to 4 s after it, spread evenly
        if (back) await api("PATCH", `/api/issues/${id}`, { status: "backlog" });
        const wait = last.at + 400 + IDLE + off - Date.now(); if (wait > 0) await sleep(wait);
        const sent = Date.now(), mark = await write(); let got = await until("heard", async () => tookIn(mark), 90_000).catch(() => null);
        if (!got) { missed++; const l = await api("GET", `/api/issues/${id}/runs`).catch(() => []), r = (Array.isArray(l) ? l : l.runs ?? l.items ?? [])[0]; const c = await api("GET", `/api/issues/${id}/comments`), t = (Array.isArray(c) ? c : c.comments ?? c.items).slice(-2).map(x => `${x.authorAgentId ? "agent" : x.authorUserId ? "person" : "server"}: ${x.body.slice(0, 160)}`);
          const again = Date.now(), m2 = await write(), g2 = await until("heard", async () => tookIn(m2), 90_000).catch(() => null);
          say(`MISS ${back ? "backlog task" : "chat"} ${key} at ${(off / 1000).toFixed(1)} s from the closing: not heard in 90 s; task ${await status()}; last run ${r?.status} ${r?.errorCode ?? ""} ${String(r?.error ?? "").slice(0, 160)}; on the page: ${t.join(" || ")}; one more message: ${g2 ? `heard after ${Math.round((g2.at - again) / 1000)} s, the missed one ${g2.all.includes(mark) ? "with it" : "NOT with it"}` : "not heard either"}`); if (!g2) break; got = g2; }
        else { heardNo++; secs.push((got.at - sent) / 1000); if (got.at - sent > 30_000) { late++; say(`LATE ${key} at ${(off / 1000).toFixed(1)} s from the closing: ${Math.round((got.at - sent) / 1000)} s`); } }
        if (got.thread !== last.thread) { fresh++; say(`NEW CONVERSATION ${back ? "backlog task" : "chat"} ${key} at ${(off / 1000).toFixed(1)} s from the closing: ${last.thread.slice(5, 13)} turn ${last.turn} -> ${got.thread.slice(5, 13)} turn ${got.turn} (opened: ${got.opened})`); }
        last = got; }
    } catch (e) { say(`BROKEN ${key}: ${String(e.message).slice(0, 260)}`); } };
  await Promise.all(Array.from({ length: CHATS }, (_, n) => chat(n))); secs.sort((x, y) => x - y);
  const opens = turns().reduce((c, t) => { c[t.opened] = (c[t.opened] ?? 0) + 1; return c; }, {});
  console.log(`PARK DONE edge: heard ${heardNo}, missed ${missed}, later than 30 s ${late}, new conversation ${fresh}; seconds: middle ${secs[secs.length >> 1]?.toFixed(1)}, longest ${secs.at(-1)?.toFixed(1)}; how the program was opened at each turn: ${JSON.stringify(opens)}`);
} catch (e) { console.log("PARK BROKEN", e.stack?.slice(0, 700)); } finally { for (const k of all) try { process.kill(-k.pid, "SIGKILL"); } catch { /* gone */ } }
process.exit(0);
