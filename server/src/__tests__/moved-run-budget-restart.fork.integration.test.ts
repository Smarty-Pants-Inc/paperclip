// A run that is parked because its configuration changed before launch is prepared again, and the server dies before that
// preparation has its budget hold. The next server recovers the run. Its cost must be recorded, and in the project the
// run is prepared in. The real server on a disposable database that outlives it, the real Runner, and the repository's
// Codex fixture as the provider. A trigger in that database holds the second preparation at its reservation, so that the
// server can be ended just there. Every case prints one `OBS {...}` line.
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { randomBytes } from "node:crypto";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, openSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { sql } from "drizzle-orm";
import { createDb } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { nativeAgent, runsOf, terminal, until, type Json, type Server } from "./helpers/moved-task-server.js";

const repoRoot = path.resolve(import.meta.dirname, "../../..");
/** A program of the Runner from this checkout's build, the release build first. */
const built = (name: string) => ["release", "debug"].map(profile => path.join(repoRoot, "packages/paperclip-runner/runner/target", profile, name)).find(file => existsSync(file));
const runnerd = process.env.PAPERCLIP_RUNNER_BINARY ?? built("paperclip-runnerd"), fakeCodex = built("fake-codex-app-server");
const GATE = 4_242_424;

type Process = { state: string; parent: number; group: number; session: number; startedAt: string };

/** Every process of this machine, by its number. */
function processes() {
  const all = new Map<number, Process>();
  for (const entry of readdirSync("/proc")) {
    if (!/^\d+$/.test(entry)) continue;
    try {
      const stat = readFileSync(`/proc/${entry}/stat`, "utf8");
      // The name before the last ")" can hold spaces. What follows begins with the third field of proc(5).
      const field = stat.slice(stat.lastIndexOf(")") + 2).split(" ");
      all.set(Number(entry), { state: field[0]!, parent: Number(field[1]), group: Number(field[2]), session: Number(field[3]), startedAt: field[19]! });
    } catch { /* it ended meanwhile */ }
  }
  return all;
}

async function freePort(): Promise<number> {
  return await new Promise((resolve) => { const s = net.createServer(); s.listen(0, "127.0.0.1", () => {
    const a = s.address() as net.AddressInfo; s.close(() => resolve(a.port)); }); });
}

describe.skipIf(!runnerd || !existsSync(runnerd) || !fakeCodex)("a parked run whose next preparation is cut off by the end of its server", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let work = "", base = "", env: NodeJS.ProcessEnv, child: ChildProcess | undefined;
  /** What this file started, by number, with the start time that tells it from a later process of the same number. */
  const started = new Map<number, string>();

  /** Adds what the servers have started since, and returns what still runs. A server is ended without notice, so its
   * Runner outlives it: it is known by its parent while the server lives, and by its own number afterwards. */
  function stillRunning() {
    const all = processes();
    const ours = (pid: number) => started.has(pid) && (all.get(pid)?.startedAt ?? started.get(pid)) === started.get(pid);
    for (let found = true; found;) {
      found = false;
      for (const [pid, one] of all) {
        if (ours(pid) || ![one.parent, one.group, one.session].some(ours)) continue;
        started.set(pid, one.startedAt);
        found = true;
      }
    }
    return [...started.keys()].filter(pid => ours(pid) && all.has(pid) && all.get(pid)!.state !== "Z");
  }

  async function start() {
    const log = openSync(path.join(work, "server.log"), "a");
    child = spawn(process.execPath, ["--import", path.join(repoRoot, "server/node_modules/tsx/dist/loader.mjs"),
      "--import", path.join(repoRoot, "tests/e2e/fixtures/composer-stop-codex-loader.mjs"), path.join(repoRoot, "server/src/index.ts")],
      { cwd: path.join(repoRoot, "server"), detached: true, stdio: ["ignore", log, log], env });
    const own = child.pid === undefined ? undefined : processes().get(child.pid);
    if (own) started.set(child.pid!, own.startedAt);
    await until("health", async () => (await fetch(`${base}/api/health`)).ok, 240_000, 500);
  }
  async function killServer() {
    const c = child!; child = undefined;
    if (c.pid === undefined || c.exitCode !== null || c.signalCode !== null) return;
    const gone = new Promise<void>(r => c.once("exit", () => r()));
    // Halted first, so that it starts nothing between the look at what it started and its end.
    c.kill("SIGSTOP"); stillRunning();
    c.kill("SIGKILL"); await gone;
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
const child = spawn(${JSON.stringify(fakeCodex)}, ["--state-file", ${JSON.stringify(providerDir)} + "/state-" + process.pid + ".json", "--durable-turn-ids", ...process.argv.slice(2)], { stdio: ["pipe", "pipe", "inherit"] });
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
      PAPERCLIP_RUNNER_BINARY: runnerd, PAPERCLIP_TELEMETRY_DISABLED: "1", PAPERCLIP_DB_BACKUP_ENABLED: "false",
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
    // If the setup failed before it started anything, there is nothing to end here.
    try {
      if (child) await killServer();
      await until("everything this file started to end", async () => {
        const left = stillRunning();
        for (const pid of left) try { process.kill(pid, "SIGKILL"); } catch { /* it ended meanwhile */ }
        return left.length === 0;
      }, 30_000);
    } finally {
      await db?.$client.end();
      await database?.cleanup();
      if (work) {
        // The server stores some of its files read-only.
        execFileSync("chmod", ["-R", "u+rwX", work], { stdio: "ignore" });
        rmSync(work, { recursive: true, force: true });
      }
    }
  }, 120_000);

  const hold = <T>() => { let release!: () => void; const p = new Promise<void>(r => { release = r; }); return { p, release }; };

  async function scenario(label: string, moveIt: boolean) {
    const server = { api, db } as unknown as Server;
    const c = await api<Json>("company", "POST", "/companies", { name: `Restart ${label}` });
    const project = async (name: string) => (await api<Json>("project", "POST", `/companies/${c.id}/projects`, { name })).id as string;
    const A = await project("Project A"), B = await project("Project B");
    /** The project that a stored row really names. Any other than A and B shows as its id. */
    const named = (id: unknown) => id == null ? "none" : id === A ? "A" : id === B ? "B" : String(id);
    for (const id of [A, B]) await api("budget", "POST", `/companies/${c.id}/budgets/policies`, { scopeType: "project", scopeId: id, amount: 1_000_000, reservationCents: "100", hardStopEnabled: true });
    const agentId = await nativeAgent(server, c.id, `${label} agent`);

    const first = hold(), locked = hold(), gate = hold(), gated = hold(), open: Promise<unknown>[] = [];
    try {
      // 1. The first preparation waits in A's budget admission; A's project env changes (or the task moves): the launch check parks the run.
      const tx1 = db.transaction(async tx => {
        await tx.execute(sql`select id from projects where company_id = ${c.id} and id = ${A} for no key update`);
        locked.release(); await first.p;
        if (!moveIt) await tx.execute(sql`update projects set env = '{"MADE_UP":{"type":"plain","value":"changed"}}'::jsonb where company_id = ${c.id} and id = ${A}`);
      });
      open.push(tx1);
      await Promise.race([locked.p, tx1]);
      // 2. The gate for the preparation that follows.
      const tx2 = db.transaction(async tx => { await tx.execute(sql`select pg_advisory_xact_lock(${GATE})`); gated.release(); await gate.p; });
      open.push(tx2);
      await Promise.race([gated.p, tx2]);
      // The provider's turns so far are the setup of the agents, not the task's.
      const turnCount = () => (existsSync(path.join(work, "provider/provider.log")) ? readFileSync(path.join(work, "provider/provider.log"), "utf8") : "").split("\n").filter(l => l === "turn/start").length;
      const turnsBefore = turnCount();
      const issueId = (await api<Json>("task", "POST", `/companies/${c.id}/issues`, { title: `${label} task`, projectId: A, assigneeAgentId: agentId, status: "todo" })).id as string;
      const run = await until("the run to wait in admission", async () => {
        const waits = await db.execute(sql`select 1 from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock' and query like '%"projects"%for share%'`);
        return waits.length ? (await runsOf(server, c.id, issueId)).find(r => r.ledger !== undefined) : null;
      });
      if (moveIt) await api("move", "PATCH", `/issues/${issueId}`, { projectId: B });
      first.release(); await tx1;

      const row = async () => {
        const [r] = await db.execute<Json>(sql`select status, runtime_mode, error, usage_json->>'accountingProviderWorkStarted' as mark, cost_accounting_pending as pending,
          result_json->'configurationSupersession'->>'state' as superseded, usage_json->'ledgerScope'->>'projectId' as ledger from heartbeat_runs where company_id = ${c.id} and id = ${run.id}`);
        return { ...r!, ledger: named(r!.ledger) } as Json;
      };
      const holds = async () => (await db.execute<Json>(sql`select project_id, state from budget_reservations where company_id = ${c.id} and run_id = ${run.id}`)).map(r => `${named(r.project_id)}:${r.state}`);
      // 3. The same run is prepared again and reaches its reservation. The server dies there.
      const waiter = await until("the second preparation to wait at the gate", async () =>
        (await db.execute<Json>(sql`select pid from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock' and wait_event = 'advisory' and query like '%configurationSupersession,state%'`))[0], 240_000);
      const beforeKill: Json = { ...(await row()), holds: await holds(), turns: turnCount() - turnsBefore };
      await killServer();
      await db.execute(sql`select pg_terminate_backend(${waiter.pid})`);
      gate.release(); await tx2;
      // 4. The next server recovers it.
      await start();
      await until("the run to end", async () => terminal.includes(String((await row()).status)), 300_000, 500);
      // A run whose cost is never settled is what the cases below would show, so the wait for it may run out.
      await until("accounting", async () => (await row()).pending === false, 180_000, 500).catch(() => null);
      const costs = (await db.execute<Json>(sql`select project_id, cost_cents, cost_status, input_tokens, output_tokens from cost_events where company_id = ${c.id} and heartbeat_run_id = ${run.id}`))
        .map(({ project_id, ...cost }) => ({ project: named(project_id), ...cost }));
      const recovery = (await db.execute<Json>(sql`select payload->>'runnerDisposition' as d from heartbeat_run_events where company_id = ${c.id} and run_id = ${run.id} and event_type = 'native.recovery.transition'`)).map(r => r.d);
      const after = { ...(await row()), holds: await holds(), charged: costs.map(cost => cost.project), costs, recovery, turns: turnCount() - turnsBefore,
        runs: (await runsOf(server, c.id, issueId)).length } as Json;
      process.stdout.write(`OBS ${JSON.stringify({ case: label, run: run.id.slice(0, 8), beforeKill, ended: after })}\n`);
      return after;
    } finally {
      // A case that fails on its way leaves no transaction open.
      first.release(); gate.release();
      await Promise.allSettled(open);
    }
  }

  it("records the cost of the recovered run, and settles its hold", async () => {
    const after = await scenario("same-project", false);
    expect({ status: after.status, holds: after.holds, charged: after.charged, turns: after.turns })
      .toEqual({ status: "succeeded", holds: ["A:settled"], charged: ["A"], turns: 1 });
  }, 900_000);

  it("moves the hold of a recovered run whose task had moved, and that project pays", async () => {
    const after = await scenario("moved", true);
    expect({ status: after.status, holds: after.holds, charged: after.charged, turns: after.turns })
      .toEqual({ status: "succeeded", holds: ["B:settled"], charged: ["B"], turns: 1 });
  }, 900_000);
});
