// node park.mjs TREE PORT OUT : tasks with and without an open question card are stopped, blocked or put into the backlog; then the person writes. Heard? After how long? If never: 'In progress', then one more message.
import { spawn } from "node:child_process"; import { randomUUID } from "node:crypto"; import { createRequire } from "node:module"; import fs from "node:fs"; import path from "node:path"; import os from "node:os";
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
  for (const [n, p, role] of [["page", P, "api"], ["c1", +port + 10, "controller"]]) { start(n, [...tsx, "server/src/index.ts"], { PORT: String(p), DATABASE_URL: url, PAPERCLIP_API_URL: `http://127.0.0.1:${p}`, PAPERCLIP_SERVER_ROLE: role, PAPERCLIP_CROSS_PROCESS_DIRECT_DATABASE_ENDPOINTS: new URL(url).host,
    PAPERCLIP_STORAGE_LOCAL_DIR: path.join(home, "instances/race/data/storage"), PAPERCLIP_SECRETS_MASTER_KEY_FILE: path.join(home, "instances/race/secrets/master.key"), PAPERCLIP_DB_BACKUP_ENABLED: "false" }); await health(p); }
  await api("POST", "/api/auth/sign-up/email", { name: "Test Person", email: "person@example.test", password: "test-only-pass-1" }); await api("POST", "/api/bootstrap/claim", {});
  await api("PATCH", "/api/instance/settings/experimental", { enableAgentChat: true, enableClassicTaskInterface: false, enableNativeRunner: true }); const company = await api("POST", "/api/companies", { name: "Park test" });
  const { default: postgres } = await import(createRequire(path.join(tree, "packages/db/package.json")).resolve("postgres")), sql = postgres(url, { max: 1 });
  const agents = []; for (let i = 0; i < 40; i++) agents.push(await api("POST", `/api/companies/${company.id}/agents`, { name: `Agent ${i}`, role: "engineer", adapterType: "paperclip_runner", adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini" }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } }));
  const chats = []; for (const a of agents) chats.push((await api("POST", `/api/companies/${company.id}/chats/${a.id}`, {})).id);
  let at = 0;
  for (const k of (process.env.BURSTS ?? "5,9,10,12,20,40").split(",").map(Number)) {
    const began = Date.now(), took = []; const sends = Array.from({ length: k }, (_, i) => { const id = chats[(at + i) % chats.length]; return fetch(`${base}/api/issues/${id}/comments`, { method: "POST", headers: { origin: base, cookie, "content-type": "application/json" }, body: JSON.stringify({ body: `MARK-B${k}-${i}`, clientRequestId: randomUUID() }), signal: AbortSignal.timeout(120_000) }).then(r => { took.push([r.status, Date.now() - began]); }, e => { took.push([e.name, Date.now() - began]); }); });
    at += k; const all = Promise.all(sends).then(() => true);
    if (!await Promise.race([all, sleep(20_000).then(() => false)])) {
      const rows = await sql`select application_name as app, state, wait_event_type as w, wait_event as e, round(extract(epoch from now() - state_change))::int as s, left(regexp_replace(query, '\\s+', ' ', 'g'), 150) as q from pg_stat_activity where datname = current_database() and state <> 'idle' order by 1, 2`;
      say(`BURST ${k}: STANDS after 20 s; answered so far ${took.length}`); const c = {}; for (const r of rows) { const key = `${r.app} | ${r.state} | ${r.w ?? ""}/${r.e ?? ""} | ${r.q}`; c[key] = (c[key] ?? 0) + 1; } for (const [q, n] of Object.entries(c).sort((x, y) => y[1] - x[1]).slice(0, 14)) console.log(`   ${n} x ${q}`);
      const t = Date.now(), other = await fetch(`${base}/api/companies/${company.id}/agents`, { headers: { cookie }, signal: AbortSignal.timeout(15_000) }).then(r => r.status, e => e.name); console.log(`   another page meanwhile: ${other} after ${Date.now() - t} ms; health: ${await fetch(`${base}/api/health`, { signal: AbortSignal.timeout(10_000) }).then(r => r.status, e => e.name)}`);
      await all; const ok = took.filter(x => x[0] < 300); say(`BURST ${k}: saved ${ok.length} of ${k}, last after ${Math.round(Math.max(...took.map(x => x[1])) / 1000)} s, failed ${JSON.stringify(took.filter(x => !(x[0] < 300)).slice(0, 3))}`);
      const again = await fetch(`${base}/api/companies/${company.id}/agents`, { headers: { cookie }, signal: AbortSignal.timeout(15_000) }).then(r => r.status, e => e.name); say(`BURST ${k}: two minutes later another page says ${again}`); if (again !== 200) break;
    } else say(`BURST ${k}: saved ${took.filter(x => x[0] < 300).length} of ${k}, last after ${(Math.max(...took.map(x => x[1])) / 1000).toFixed(1)} s`);
    await sleep(15_000);
  }
  console.log("PARK DONE burst"); await sql.end();
} catch (e) { console.log("PARK BROKEN", e.stack?.slice(0, 700)); } finally { for (const k of all) try { process.kill(-k.pid, "SIGKILL"); } catch { /* gone */ } }
process.exit(0);
