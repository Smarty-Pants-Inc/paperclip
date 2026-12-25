// node step.mjs OLDTREE NEWTREE PORT OUT : chats on the old servers, the step to the new ones (page server and three controllers, one after another), the same chats go on; then the step back.
import { spawn } from "node:child_process"; import { randomUUID } from "node:crypto"; import { createRequire } from "node:module"; import fs from "node:fs"; import path from "node:path"; import os from "node:os";
const [OLD, NEW, port, out] = process.argv.slice(2), here = path.dirname(new URL(import.meta.url).pathname), dir = fs.mkdtempSync(path.join(os.tmpdir(), "step-")), home = path.join(dir, "home"), LONG = +(process.env.LONG ?? 12);
fs.mkdirSync(path.join(dir, "codex-home"), { recursive: true }); fs.mkdirSync(out, { recursive: true }); const cmd = path.join(dir, "codex");
fs.writeFileSync(cmd, `#!/bin/sh\nSTEP_DIR='${dir}' exec '${process.execPath}' '${here}/codex.mjs' "$@"\n`, { mode: 0o755 });
const P = +port + 5, base = `http://127.0.0.1:${P}`, env = { PATH: process.env.PATH, HOME: dir, LANG: "C.UTF-8", TMPDIR: dir, NODE_ENV: "test", PAPERCLIP_HOME: home, PAPERCLIP_INSTANCE_ID: "race", PAPERCLIP_CONFIG: path.join(home, "instances/race/config.json"),
  PAPERCLIP_E2E_BUILD_UI: "0", PAPERCLIP_UI_DEV_MIDDLEWARE: "false", PAPERCLIP_OPEN_ON_LISTEN: "false", PAPERCLIP_BIND: "loopback", PAPERCLIP_DEPLOYMENT_MODE: "authenticated", PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", PAPERCLIP_PUBLIC_URL: base,
  BETTER_AUTH_SECRET: "test-only-secret-test-only-secret-1234", PAPERCLIP_AGENT_JWT_SECRET: "test-only-jwt-secret-00000000000000000", PAPERCLIP_DECISION_SIGNING_SECRET: "test-only-decision-secret-000000000000", PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: "test-only-tool-secret-0000000000000000",
  PAPERCLIP_TELEMETRY_DISABLED: "1", DO_NOT_TRACK: "1", CARGO_HOME: "/usr/local/cargo", RUSTUP_HOME: process.env.RUSTUP_HOME ?? "/usr/local/rustup", PAPERCLIP_STOP_CODEX_COMMAND: cmd, CODEX_HOME: path.join(dir, "codex-home"), OPENAI_API_KEY: "fixture-key", PAPERCLIP_CROSS_PROCESS_WORK: "true" };
const sleep = ms => new Promise(r => setTimeout(r, ms)), until = async (what, f, ms = 90_000) => { const end = Date.now() + ms; for (;;) { const v = await f().catch(() => null); if (v) return v; if (Date.now() > end) throw new Error(`timeout: ${what}`); await sleep(200); } };
const all = new Set(), start = (name, tree, args, extra) => { const l = fs.openSync(path.join(out, `${name}.log`), "a"), k = spawn("node", args, { cwd: tree, env: { ...env, ...extra }, stdio: ["ignore", l, l], detached: true }); all.add(k); k.on("exit", () => all.delete(k)); return k; };
const tsx = ["--import", "./cli/node_modules/tsx/dist/loader.mjs", "--import", "./tests/e2e/fixtures/composer-stop-codex-loader.mjs"], health = p => until(`health ${p}`, async () => (await fetch(`http://127.0.0.1:${p}/api/health`)).ok, 240_000);
let cookie = "", bad = 0;
const api = async (method, url, body) => { const r = await fetch(base + url, { method, headers: { origin: base, cookie, ...(body ? { "content-type": "application/json" } : {}) }, body: body ? JSON.stringify(body) : undefined }); const set = r.headers.getSetCookie?.() ?? []; if (set.length) cookie = set.map(c => c.split(";")[0]).join("; ");
  const t = await r.text(); if (!r.ok) throw new Error(`${method} ${url} ${r.status} ${t.slice(0, 400)}`); try { return JSON.parse(t); } catch { return t; } };
try {
  // The first process only keeps the test database; no chat runs on it and nobody asks it.
  start("database", OLD, ["--import", path.join(here, "endpoint.mjs"), ...tsx, "tests/e2e/start-e2e-server.ts"], { PORT: port, PAPERCLIP_API_URL: `http://127.0.0.1:${port}`, PAPERCLIP_SERVER_ROLE: "api" }); await health(port);
  const url = JSON.parse(fs.readFileSync(env.PAPERCLIP_CONFIG)).database.connectionString;
  const one = (name, p, role, tree) => start(name, tree, [...tsx, "server/src/index.ts"], { PORT: String(p), DATABASE_URL: url, PAPERCLIP_API_URL: `http://127.0.0.1:${p}`, PAPERCLIP_SERVER_ROLE: role, PAPERCLIP_CROSS_PROCESS_DIRECT_DATABASE_ENDPOINTS: new URL(url).host,
    PAPERCLIP_STORAGE_LOCAL_DIR: path.join(home, "instances/race/data/storage"), PAPERCLIP_SECRETS_MASTER_KEY_FILE: path.join(home, "instances/race/secrets/master.key"), PAPERCLIP_DB_BACKUP_ENABLED: "false" });
  const set = [["page", P, "api"], ["c1", +port + 10, "controller"], ["c2", +port + 20, "controller"], ["c3", +port + 30, "controller"]], live = {};
  for (const [n, p, r] of set) { live[n] = one(n, p, r, OLD); await health(p); }
  const step = async (tree, what) => { const began = Date.now(); for (const [n, p, r] of [...set.slice(1), set[0]]) { const k = live[n], gone = new Promise(done => k.once("exit", done));
    if (process.env.DRAIN === "1") { const u = `http://127.0.0.1:${p}/api/instance/task-drain`, h = { origin: base, cookie, "content-type": "application/json" }, t = Date.now(), on = await fetch(u, { method: "POST", headers: h, body: "{}" }); if (!on.ok) throw new Error(`drain ${n} ${on.status} ${(await on.text()).slice(0, 200)}`);
      const end = Date.now() + 600_000; let st; for (;;) { st = await (await fetch(u, { headers: h })).json(); if (st.quiescent || Date.now() > end) break; await sleep(500); } console.log(`  ${what} ${n}: quiescent ${st.quiescent} after ${Math.round((Date.now() - t) / 1000)} s`); if (!st.quiescent) throw new Error("never quiescent"); }
    process.kill(k.pid, "SIGTERM");
    if (!await Promise.race([gone.then(() => true), sleep(150_000).then(() => false)])) { console.log(`STEP ${what}: ${n} didn't end in 150 s, killed`); process.kill(-k.pid, "SIGKILL"); await gone; } live[n] = one(n, p, r, tree); await health(p); } console.log(`STEP ${what}: all four changed in ${Math.round((Date.now() - began) / 1000)} s`); };
  await api("POST", "/api/auth/sign-up/email", { name: "Test Person", email: "person@example.test", password: "test-only-pass-1" }); await api("POST", "/api/bootstrap/claim", {});
  await api("PATCH", "/api/instance/settings/experimental", { enableAgentChat: true, enableClassicTaskInterface: false, enableNativeRunner: true }); const company = await api("POST", "/api/companies", { name: "Step test" });
  const list = async id => { const l = await api("GET", `/api/issues/${id}/comments`); return Array.isArray(l) ? l : l.comments ?? l.items; }; let no = 0;
  const say = async (c, text = "") => { const mark = `MARK-${c.key}-${++no}`; await api("POST", `/api/issues/${c.id}/comments`, { body: `${mark} ${text}`.trim(), clientRequestId: randomUUID() }); return mark; };
  const heard = async (c, mark, ms = 180_000) => { const a = await until(`${c.key}: reply to ${mark}`, async () => (await list(c.id)).find(m => m.authorAgentId && m.body.includes(`Reply to ${mark}:`)), ms); const m = /turn (\d+) of (\w+)/.exec(a.body); return { turn: +m[1], thread: m[2], blue: a.body.includes("heard Blue") }; };
  const chats = [];
  for (const life of ["warm", "per_turn"]) for (const kind of (process.env.KINDS ?? "long,short,atwork,card").split(",")) { const key = `${kind}${life === "warm" ? "W" : "P"}`.toUpperCase().replace(/[^A-Z0-9]/g, "");
    const agent = await api("POST", `/api/companies/${company.id}/agents`, { name: `Agent ${key}`, role: "engineer", adapterType: "paperclip_runner", adapterConfig: { provider: "codex", model: "gpt-5.1-codex-mini", ...(life === "per_turn" ? { lifecycleMode: "per_turn" } : {}) }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } });
    chats.push({ key, kind, life, id: (await api("POST", `/api/companies/${company.id}/chats/${agent.id}`, {})).id }); }
  await Promise.all(chats.map(async (c, n) => { await sleep(n * 700); for (let i = 0; i < (c.kind === "long" ? LONG : 2); i++) c.before = await heard(c, await say(c)); }));
  for (const [tree, what] of [[NEW, "forward"], [OLD, "back"]]) {
    for (const c of chats) c.last = c.before; const going = chats.filter(c => !c.stuck);
    await Promise.all(going.map(async (c, n) => { await sleep(n * 300); if (c.kind.startsWith("atwork")) { c.open = await say(c, "SLOWLY"); await until("at work", async () => fs.readFileSync(`${dir}/provider.log`, "utf8").includes(`"word":"${c.open}"`)); }
      if (c.kind === "card") { await say(c, "PUT UP A CARD"); c.card = (await until("card", async () => { const l = await api("GET", `/api/issues/${c.id}/interactions`); return (Array.isArray(l) ? l : l.interactions ?? l.items ?? []).find(x => x.status === "pending"); })).id; await sleep(3000); } }));
    const during = going.filter(c => c.kind.startsWith("during")).map(async (c, i) => { await sleep(4000 + i * 9000); c.open = await say(c, i % 2 ? "SLOWLY" : ""); });
    await step(tree, what); await Promise.all(during);
    await Promise.all(going.map(async (c, n) => { let note = ""; await sleep(n * 700); try {
        if (c.kind.startsWith("atwork") || c.kind.startsWith("during")) { try { const w = await heard(c, c.open, 200_000); note += ` its open turn answered in ${w.thread} (turn ${w.turn})`; } catch { note += " its open turn NOT answered in 200 s"; } }
        if (c.kind === "card") { await api("POST", `/api/issues/${c.id}/interactions/${c.card}/respond`, { answers: [{ questionId: "q1", optionIds: ["blue"] }] }); await sleep(6000); }
        const now = await heard(c, await say(c)), same = now.thread === c.last.thread; c.before = now; if (!same) bad++;
        console.log(`CHAT ${what} ${c.life} ${c.kind}: ${same ? "SAME" : "*** NEW"} conversation (${c.last.thread} turn ${c.last.turn} -> ${now.thread} turn ${now.turn})${note}`); } catch (e) { bad++; c.stuck = true; console.log(`CHAT ${what} ${c.life} ${c.kind}: *** ${String(e.message).slice(0, 200)}${note}`);
          const runs = await api("GET", `/api/issues/${c.id}/runs`).catch(x => String(x)), l = Array.isArray(runs) ? runs : runs.runs ?? runs.items ?? [];
          console.log(`  its runs: ${l.slice(0, 5).map(x => [String(x.runId ?? x.id).slice(0, 8), x.status, x.errorCode ?? "", String(x.error ?? "").slice(0, 160), x.createdAt, x.finishedAt].join(" ")).join(" | ") || JSON.stringify(runs).slice(0, 300)}`); } }));
  }
  console.log(`STEP ROUND ${bad ? "FAIL" : "PASS"} ${bad} of ${chats.length * 2} not as wanted`);
} catch (e) { bad++; console.log("STEP ROUND BROKEN", e.stack?.slice(0, 700)); } finally { for (const k of all) try { process.kill(-k.pid, "SIGKILL"); } catch { /* gone */ } }
process.exit(bad ? 1 : 0);
