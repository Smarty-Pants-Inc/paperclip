// A run that is parked because its configuration changed before launch is prepared again, and the server dies before that
// preparation has its budget hold. The next server recovers the run. Its cost must be recorded, and in the project the
// run is prepared in. The real server on a disposable database that outlives it, the real Runner, and the repository's
// Codex fixture as the provider. A trigger in that database holds the second preparation at its reservation, so that the
// server can be ended just there. Every case prints one `OBS {...}` line.
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { randomBytes } from "node:crypto";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, openSync, readdirSync, readFileSync, readlinkSync, rmSync, writeFileSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { sql } from "drizzle-orm";
import { createDb } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { nativeAgent, nativeBinaries, runsOf, terminal, until, type Json, type Server } from "./helpers/moved-task-server.js";

const repoRoot = path.resolve(import.meta.dirname, "../../..");
const target = path.join(repoRoot, "packages/paperclip-runner/runner/target/release");
const GATE = 4_242_424;

async function freePort(): Promise<number> {
  return await new Promise((resolve) => { const s = net.createServer(); s.listen(0, "127.0.0.1", () => {
    const a = s.address() as net.AddressInfo; s.close(() => resolve(a.port)); }); });
}

describe.skipIf(!nativeBinaries)("a parked run whose next preparation is cut off by the end of its server", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let work = "", base = "", env: NodeJS.ProcessEnv, child: ChildProcess | undefined;

  async function start() {
    const log = openSync(path.join(work, "server.log"), "a");
    child = spawn(process.execPath, ["--import", path.join(repoRoot, "server/node_modules/tsx/dist/loader.mjs"),
      "--import", path.join(repoRoot, "tests/e2e/fixtures/composer-stop-codex-loader.mjs"), path.join(repoRoot, "server/src/index.ts")],
      { cwd: path.join(repoRoot, "server"), detached: true, stdio: ["ignore", log, log], env });
    await until("health", async () => (await fetch(`${base}/api/health`)).ok, 240_000, 500);
  }
  async function killServer() {
    const c = child!; const gone = new Promise<void>(r => c.once("exit", () => r()));
    c.kill("SIGKILL"); await gone; child = undefined;
  }
  const api = async <T = any>(label: string, method: string, url: string, body?: unknown): Promise<T> => {
    const res = await fetch(`${base}/api${url}`, { method, headers: { "content-type": "application/json" }, body: body === undefined ? undefined : JSON.stringify(body) });
    const text = await res.text();
    if (!res.ok) throw new Error(`${label} -> ${res.status} ${text.slice(0, 300)}`);
    return (text ? JSON.parse(text) : null) as T;
  };

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-moved-restart-");
    db = createDb(database.connectionString);
    work = mkdtempSync(path.join(os.tmpdir(), "paperclip-moved-restart-"));
    const providerDir = path.join(work, "provider");
    for (const d of ["provider", "codex-home", "agent", "home", "tmp"]) mkdirSync(path.join(work, d), { recursive: true });
    const command = path.join(providerDir, "codex");
    writeFileSync(command, `#!${process.execPath}
const { spawn } = require("node:child_process");
const { appendFileSync } = require("node:fs");
const { createInterface } = require("node:readline");
const child = spawn(${JSON.stringify(path.join(target, "fake-codex-app-server"))}, ["--state-file", ${JSON.stringify(providerDir)} + "/state-" + process.pid + ".json", "--durable-turn-ids", ...process.argv.slice(2)], { stdio: ["pipe", "pipe", "inherit"] });
child.stdout.pipe(process.stdout);
createInterface({ input: process.stdin }).on("line", line => { try { const f = JSON.parse(line); if (f.method) appendFileSync(${JSON.stringify(providerDir)} + "/provider.log", f.method + "\\n"); } catch {} child.stdin.write(line + "\\n"); });
process.stdin.on("end", () => child.stdin.end());
child.on("exit", code => process.exit(code ?? 0));
`);
    chmodSync(command, 0o755);
    const port = await freePort();
    base = `http://127.0.0.1:${port}`;
    writeFileSync(path.join(work, "master.key"), randomBytes(32).toString("base64"), { mode: 0o600 });
    writeFileSync(path.join(work, "config.json"), JSON.stringify({
      $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
      database: { mode: "postgres", connectionString: database.connectionString, backup: { enabled: false, intervalMinutes: 60, dir: path.join(work, "backups") } },
      logging: { mode: "file", logDir: path.join(work, "logs") },
      server: { deploymentMode: "local_trusted", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
      auth: { baseUrlMode: "auto", disableSignUp: false },
      secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: path.join(work, "master.key") } },
      telemetry: { enabled: false }, updates: { checkEnabled: false },
    }), { mode: 0o600 });
    env = { PATH: process.env.PATH, NODE_ENV: "test", TMPDIR: path.join(work, "tmp"), HOME: path.join(work, "home"),
      PAPERCLIP_HOME: path.join(work, "home"), PAPERCLIP_CONFIG: path.join(work, "config.json"), PAPERCLIP_INSTANCE_ID: "moved-restart",
      DATABASE_URL: database.connectionString, PAPERCLIP_PUBLIC_URL: base, PAPERCLIP_API_URL: base,
      PAPERCLIP_AGENT_JWT_SECRET: randomBytes(24).toString("hex"), PAPERCLIP_DECISION_SIGNING_SECRET: randomBytes(32).toString("hex"),
      PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomBytes(24).toString("hex"), BETTER_AUTH_SECRET: randomBytes(24).toString("hex"),
      CODEX_HOME: path.join(work, "codex-home"), OPENAI_API_KEY: "made-up-fixture-key", PAPERCLIP_STOP_CODEX_COMMAND: command,
      PAPERCLIP_RUNNER_BINARY: path.join(target, "paperclip-runnerd"), PAPERCLIP_TELEMETRY_DISABLED: "1", PAPERCLIP_DB_BACKUP_ENABLED: "false",
      PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false", SERVE_UI: "false", PAPERCLIP_MIGRATION_PROMPT: "never",
      PAPERCLIP_OPEN_ON_LISTEN: "false", HEARTBEAT_SCHEDULER_INTERVAL_MS: "10000" };
    await start();
    await api("native", "PATCH", "/instance/settings/experimental", { enableNativeRunner: true });
    // Holds a preparation-again inside its budget reservation while the test holds GATE.
    await db.$client.unsafe(`
      create function public.reservation_gate() returns trigger language plpgsql as $$
      begin
        if old.result_json #>> '{configurationSupersession,state}' = 'ready' and new.result_json #>> '{configurationSupersession,state}' = 'preparing'
        then perform pg_advisory_xact_lock(${GATE}); end if;
        return new;
      end $$;
      create trigger reservation_gate before update on heartbeat_runs for each row execute function public.reservation_gate();`);
  }, 600_000);

  afterAll(async () => {
    if (child) await killServer();
    for (const entry of readdirSync("/proc")) {
      if (!/^\d+$/.test(entry) || Number(entry) === process.pid) continue;
      try { if (readFileSync(`/proc/${entry}/cmdline`, "utf8").includes(work) && !readlinkSync(`/proc/${entry}/exe`).endsWith("/bash")) process.kill(Number(entry), "SIGKILL"); } catch {}
    }
    await db?.$client.end();
    await database?.cleanup();
    if (work) {
      // The server stores some of its files read-only.
      execFileSync("chmod", ["-R", "u+rwX", work], { stdio: "ignore" });
      rmSync(work, { recursive: true, force: true });
    }
  }, 120_000);

  const hold = <T>() => { let release!: () => void; const p = new Promise<void>(r => { release = r; }); return { p, release }; };

  async function scenario(label: string, moveIt: boolean) {
    const server = { api, db } as unknown as Server;
    const c = await api<Json>("company", "POST", "/companies", { name: `Restart ${label}` });
    const project = async (name: string) => (await api<Json>("project", "POST", `/companies/${c.id}/projects`, { name })).id as string;
    const A = await project("Project A"), B = await project("Project B");
    for (const id of [A, B]) await api("budget", "POST", `/companies/${c.id}/budgets/policies`, { scopeType: "project", scopeId: id, amount: 1_000_000, reservationCents: "100", hardStopEnabled: true });
    const agentId = await nativeAgent(server, c.id, `${label} agent`);

    // 1. The first preparation waits in A's budget admission; A's project env changes (or the task moves): the launch check parks the run.
    const first = hold(), locked = hold();
    const tx1 = db.transaction(async tx => {
      await tx.execute(sql`select id from projects where id = ${A} for no key update`);
      locked.release(); await first.p;
      if (!moveIt) await tx.execute(sql`update projects set env = '{"MADE_UP":{"type":"plain","value":"changed"}}'::jsonb where id = ${A}`);
    });
    await locked.p;
    // 2. The gate for the preparation that follows.
    const gate = hold(), gated = hold();
    const tx2 = db.transaction(async tx => { await tx.execute(sql`select pg_advisory_xact_lock(${GATE})`); gated.release(); await gate.p; });
    await gated.p;
    const issueId = (await api<Json>("task", "POST", `/companies/${c.id}/issues`, { title: `${label} task`, projectId: A, assigneeAgentId: agentId, status: "todo" })).id as string;
    const run = await until("the run to wait in admission", async () => {
      const waits = await db.execute(sql`select 1 from pg_stat_activity where wait_event_type = 'Lock' and query like '%"projects"%for share%'`);
      return waits.length ? (await runsOf(server, c.id, issueId)).find(r => r.ledger !== undefined) : null;
    });
    if (moveIt) await api("move", "PATCH", `/issues/${issueId}`, { projectId: B });
    first.release(); await tx1;

    const row = async () => (await db.execute<Json>(sql`select status, runtime_mode, error, usage_json->>'accountingProviderWorkStarted' as mark,
      result_json->'configurationSupersession'->>'state' as superseded, usage_json->'ledgerScope'->>'projectId' as ledger from heartbeat_runs where id = ${run.id}`))[0]!;
    const holds = async () => (await db.execute<Json>(sql`select case when project_id = ${A} then 'A' else 'B' end || ':' || state as h from budget_reservations where run_id = ${run.id}`)).map(r => r.h);
    // 3. The same run is prepared again and reaches its reservation. The server dies there.
    const waiter = await until("the second preparation to wait at the gate", async () =>
      (await db.execute<Json>(sql`select pid from pg_stat_activity where wait_event_type = 'Lock' and wait_event = 'advisory' and query like '%configurationSupersession,state%'`))[0], 240_000);
    const turnCount = () => (existsSync(path.join(work, "provider/provider.log")) ? readFileSync(path.join(work, "provider/provider.log"), "utf8") : "").split("\n").filter(l => l === "turn/start").length;
    const turnsBefore = turnCount();
    const beforeKill: Json = { ...(await row()), holds: await holds(), turns: turnsBefore };
    await killServer();
    await db.execute(sql`select pg_terminate_backend(${waiter.pid})`);
    gate.release(); await tx2;
    // 4. The next server recovers it.
    await start();
    const ended = await until("the run to end", async () => { const r = await row(); return terminal.includes(String(r.status)) ? r : null; }, 300_000, 500);
    await until("accounting", async () => (await db.execute(sql`select 1 from heartbeat_runs where id = ${run.id} and cost_accounting_pending = false`)).length, 180_000, 500).catch(() => null);
    const costs = (await db.execute<Json>(sql`select case when project_id = ${A} then 'A' when project_id = ${B} then 'B' else 'none' end as p, cost_cents, cost_status, input_tokens, output_tokens from cost_events where heartbeat_run_id = ${run.id}`));
    const recovery = (await db.execute<Json>(sql`select payload->>'runnerDisposition' as d from heartbeat_run_events where run_id = ${run.id} and event_type = 'native.recovery.transition'`)).map(r => r.d);
    const turns = turnCount() - turnsBefore;
    const usage = (await db.execute<Json>(sql`select usage_json->'inputTokens' as i, usage_json->'outputTokens' as o, usage_json->>'costStatus' as cs from heartbeat_runs where id = ${run.id}`))[0];
    const runCount = (await runsOf(server, c.id, issueId)).length;
    const after: Json = { ...(await row()), holds: await holds(), costs, recovery, turns, usage, runCount, project: { A: "A", B: "B" } };
    process.stdout.write(`OBS ${JSON.stringify({ case: label, beforeKill: { ...beforeKill, ledger: beforeKill.ledger === A ? "A" : "B" }, ended: { ...after, ledger: ended.ledger === A ? "A" : "B" } })}\n`);
    return after;
  }

  it("records the cost of the recovered run, and settles its hold", async () => {
    const after = await scenario("same-project", false);
    expect({ status: after.status, holds: after.holds, costs: after.costs.map((cost: Json) => cost.p), turns: after.turns })
      .toEqual({ status: "succeeded", holds: ["A:settled"], costs: ["A"], turns: 1 });
  }, 900_000);

  it("moves the hold of a recovered run whose task had moved, and that project pays", async () => {
    const after = await scenario("moved", true);
    expect({ status: after.status, holds: after.holds, costs: after.costs.map((cost: Json) => cost.p), turns: after.turns })
      .toEqual({ status: "succeeded", holds: ["B:settled"], costs: ["B"], turns: 1 });
  }, 900_000);
});
