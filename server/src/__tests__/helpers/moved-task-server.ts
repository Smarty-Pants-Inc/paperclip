import { expect } from "vitest";
import { execFileSync, spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { chmodSync, copyFileSync, existsSync, mkdirSync, mkdtempSync, openSync, readdirSync, readFileSync, readlinkSync, renameSync, rmSync, writeFileSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { sql } from "drizzle-orm";
import { createDb } from "@paperclipai/db";

// The real server for tests about a task that moves to another project. Black box: it runs as its own process from this
// checkout (tests/e2e/start-e2e-server.ts, local_trusted, its own home and disposable embedded database), with the test
// process as its ancestor, so the test is the local board operator. Everything a person does goes through the server's HTTP
// routes. The server's own database is read to observe what a run stored; the only rows written there are an arrangement
// that no route offers in one call. Agents: the `process` adapter (a shell command), and the real runner daemon with the
// repository's deterministic Codex fixture as the provider. No provider credential is used; secrets are made at run time,
// given only to the server, and never printed.

const repoRoot = path.resolve(import.meta.dirname, "../../../..");
export const terminal = ["succeeded", "failed", "cancelled", "timed_out"];
const runnerDir = path.join(repoRoot, "packages/paperclip-runner/runner/target");
const runnerd = process.env.PAPERCLIP_RUNNER_BINARY ?? path.join(runnerDir, "release/paperclip-runnerd");
const fakeCodex = [path.join(runnerDir, "release/fake-codex-app-server"), path.join(runnerDir, "debug/fake-codex-app-server")]
  .find(file => existsSync(file)) ?? path.join(runnerDir, "release/fake-codex-app-server");
/** The native cases need the runner daemon and the Codex fixture. */
export const nativeBinaries = existsSync(runnerd) && existsSync(fakeCodex);

async function freePort(): Promise<number> {
  return await new Promise((resolve, reject) => {
    const probe = net.createServer();
    probe.once("error", reject);
    probe.listen(0, "127.0.0.1", () => {
      const address = probe.address();
      probe.close(() => resolve(typeof address === "object" && address ? address.port : 0));
    });
  });
}

export async function until<T>(description: string, check: () => Promise<T | null | undefined | false>, timeoutMs = 180_000, pauseMs = 250): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = await check().catch(() => null);
    if (value) return value;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${description}`);
    await new Promise(resolve => setTimeout(resolve, pauseMs));
  }
}

/** The native provider: the fixture, logging the method of each request. A provider process that finds the file
 * CAPACITY takes it and keeps its turn open. While the turn is open it takes MOVE ({ taskId, projectId }): its agent moves
 * its own task through the Runner's own Paperclip tool (call_api), as a real agent does. At the file RELEASE the turn ends
 * as Codex ends one when the model is at capacity, which leaves the task open and gives the run a waiting retry. */
function writeProviderCommand(dir: string): string {
  const source = `#!${process.execPath}
const { spawn } = require("node:child_process");
const { appendFileSync, existsSync, readFileSync, rmSync } = require("node:fs");
const { createInterface } = require("node:readline");
const dir = ${JSON.stringify(dir)};
const log = (line) => appendFileSync(dir + "/provider.log", process.pid + " " + line + "\\n");
const take = (name) => { const file = dir + "/" + name; if (!existsSync(file)) return null; const text = readFileSync(file, "utf8"); rmSync(file); return text; };
const held = take("CAPACITY") !== null;
const child = spawn(${JSON.stringify(fakeCodex)}, ["--state-file", dir + "/state-" + process.pid + ".json", "--durable-turn-ids",
  ...(held ? ["--hold-turn"] : []), ...process.argv.slice(2)], { stdio: ["pipe", "pipe", "inherit"] });
const send = (frame) => process.stdout.write(JSON.stringify(frame) + "\\n");
let threadId = null, turnId = null, startId = null, poll = null;
function holdTurn() {
  log("holds its turn");
  poll = setInterval(() => {
    const move = take("MOVE");
    if (move !== null) {
      const { taskId, projectId } = JSON.parse(move);
      send({ id: "self-move", method: "item/tool/call", params: { threadId, turnId, callId: "self-move", tool: "call_api",
        arguments: { operationId: "PATCH /api/issues/{id}", pathParams: { id: taskId }, body: { projectId } } } });
    }
    if (take("RELEASE") !== null) {
      clearInterval(poll);
      log("ends its turn at capacity");
      send({ method: "turn/completed", params: { threadId, turn: { id: turnId, status: "failed", items: [], error: {
        message: "Selected model is at capacity. Please try a different model.", codexErrorInfo: "serverOverloaded" } } } });
    }
  }, 50);
}
createInterface({ input: child.stdout }).on("line", (line) => {
  process.stdout.write(line + "\\n");
  let frame = null; try { frame = JSON.parse(line); } catch {}
  if (frame && frame.result && frame.result.thread) threadId = frame.result.thread.id;
  if (held && !poll && frame && frame.id !== undefined && frame.id === startId && frame.result && frame.result.turn) {
    turnId = frame.result.turn.id;
    holdTurn();
  }
});
createInterface({ input: process.stdin }).on("line", (line) => {
  let frame = null; try { frame = JSON.parse(line); } catch {}
  if (frame && frame.id === "self-move" && !frame.method) {
    const text = JSON.stringify(frame.result || frame.error || {});
    log("self-move " + (frame.result && frame.result.success === true ? "accepted" : "refused " + text.slice(0, 600)));
    return;
  }
  if (frame && frame.method) log("request " + frame.method);
  if (frame && frame.method === "turn/start") startId = frame.id;
  child.stdin.write(line + "\\n");
});
process.stdin.on("end", () => child.stdin.end());
child.on("exit", (code) => process.exit(code ?? 0));
`;
  const command = path.join(dir, "codex");
  writeFileSync(command, source);
  chmodSync(command, 0o755);
  return command;
}

export type Json = Record<string, any>;

/** For a run that ends without a comment, the server queues a next run, which copies that run. The periodic recovery can
 * clear the task's lock just before that, and then no next run comes, whether the task moved or not. Cases that need the
 * next run start the server without that recovery. A native run's own retry needs it. */
export const WITHOUT_PERIODIC_RECOVERY = { HEARTBEAT_SCHEDULER_ENABLED: "false" };

export async function startServer(extraEnv: Record<string, string> = {}) {
  const work = mkdtempSync(path.join(os.tmpdir(), "paperclip-moved-task-"));
  const providerDir = path.join(work, "provider"), tmp = path.join(work, "tmp"), agentDir = path.join(work, "agent");
  const home = path.join(work, "home"), instanceId = "moved-task", codexHome = path.join(work, "codex-home");
  for (const dir of [providerDir, codexHome, tmp, agentDir]) mkdirSync(dir, { recursive: true });
  const config = path.join(home, "instances", instanceId, "config.json");
  const port = await freePort();
  const base = `http://127.0.0.1:${port}`;
  const secret = () => randomBytes(24).toString("hex");
  const env = { ...process.env, NODE_ENV: "test", TMPDIR: tmp, PORT: String(port), PAPERCLIP_E2E_PORT: String(port), PAPERCLIP_HOME: home,
    PAPERCLIP_INSTANCE_ID: instanceId, PAPERCLIP_CONFIG: config,
    PAPERCLIP_E2E_BUILD_UI: "0", SERVE_UI: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false", PAPERCLIP_OPEN_ON_LISTEN: "false",
    PAPERCLIP_API_URL: base, PAPERCLIP_AGENT_JWT_SECRET: secret(), PAPERCLIP_DECISION_SIGNING_SECRET: secret(),
    PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: secret(), PAPERCLIP_TELEMETRY_DISABLED: "1", HEARTBEAT_SCHEDULER_INTERVAL_MS: "10000",
    PAPERCLIP_STOP_CODEX_COMMAND: writeProviderCommand(providerDir), CODEX_HOME: codexHome, OPENAI_API_KEY: "made-up-fixture-key",
    PAPERCLIP_RUNNER_BINARY: runnerd,
    NODE_OPTIONS: `${process.env.NODE_OPTIONS ?? ""} --import=${path.join(repoRoot, "tests/e2e/fixtures/composer-stop-codex-loader.mjs")}`,
    ...extraEnv };
  const serverLog = path.join(work, "server.log");
  // The Runner starts ACPX's sidecar with the server's own Node, and refuses one that others may write to, as on a hosted CI machine.
  const node = path.join(work, "node");
  copyFileSync(process.execPath, node);
  chmodSync(node, 0o555);
  const child = spawn(node, ["cli/node_modules/tsx/dist/cli.mjs", "tests/e2e/start-e2e-server.ts"],
    { cwd: repoRoot, detached: true, stdio: ["ignore", openSync(serverLog, "a"), openSync(serverLog, "a")], env });
  const exited = new Promise<void>(resolve => child.once("exit", () => resolve()));
  const exitedWithin = (ms: number) => new Promise<boolean>(resolve => {
    const timer = setTimeout(() => resolve(false), ms);
    void exited.then(() => { clearTimeout(timer); resolve(true); });
  });
  let db: ReturnType<typeof createDb> | undefined;
  async function stop() {
    try {
      await db?.$client.end().catch(() => undefined);
      if (child.pid && child.exitCode === null && child.signalCode === null) {
        try { process.kill(-child.pid, "SIGTERM"); } catch { /* already gone */ }
        if (!(await exitedWithin(30_000))) {
          try { process.kill(-child.pid, "SIGKILL"); } catch { /* already gone */ }
          await exitedWithin(10_000);
        }
      }
      // A provider process can outlive the server and still write here: ACPX's saves its session as it ends. Wait for the
      // end of each process that has this folder in its command, its working directory or its environment.
      const left = () => readdirSync("/proc").filter(entry => {
        if (!/^\d+$/.test(entry) || Number(entry) === process.pid) return false;
        try {
          return !readlinkSync(`/proc/${entry}/exe`).endsWith("/bash") && (readlinkSync(`/proc/${entry}/cwd`).startsWith(work)
            || ["cmdline", "environ"].some(file => readFileSync(`/proc/${entry}/${file}`, "utf8").includes(work)));
        } catch { return false; /* gone */ }
      });
      const signalLeft = (name: NodeJS.Signals) => { for (const entry of left()) try { process.kill(Number(entry), name); } catch { /* gone */ } };
      signalLeft("SIGTERM");
      await until("the server's processes to end", async () => left().length === 0, 20_000, 50).catch(() => signalLeft("SIGKILL"));
    } finally {
      if (process.env.MOVED_TASK_KEEP_WORK !== "1") {
        try { execFileSync("chmod", ["-R", "u+rwX", work], { stdio: "ignore" }); } catch { /* removed below as far as it can be */ }
        rmSync(work, { recursive: true, force: true });
      } else process.stdout.write(`WORK ${work}\n`);
    }
  }
  try {
    await until("the server's health route", async () => (await fetch(`${base}/api/health`)).ok, 300_000, 500);
    const connectionString = (JSON.parse(readFileSync(config, "utf8")) as { database?: { connectionString?: unknown } }).database?.connectionString;
    if (typeof connectionString !== "string") throw new Error("the server's config file names no database");
    db = createDb(connectionString);
    const api = async <T = any>(label: string, method: string, url: string, body?: unknown): Promise<T> => {
      let res: Response;
      try {
        res = await fetch(`${base}/api${url}`, { method, headers: { "content-type": "application/json" },
          body: body === undefined ? undefined : JSON.stringify(body) });
      } catch (error) { throw new Error(`${label} -> no answer: ${String((error as Error).cause ?? error)}`, { cause: error }); }
      const text = await res.text();
      if (!res.ok) throw new Error(`${label} -> ${res.status} ${text.slice(0, 200)}`);
      return (text ? JSON.parse(text) : null) as T;
    };
    await api("enable the native runner", "PATCH", "/instance/settings/experimental", { enableNativeRunner: true });
    const providerLog = () => existsSync(path.join(providerDir, "provider.log")) ? readFileSync(path.join(providerDir, "provider.log"), "utf8") : "";
    const signal = (name: NodeJS.Signals) => { process.kill(-child.pid!, name); };
    return { api, db: db!, base, work, agentDir, providerDir, providerLog, signal, exitedWithin, stop };
  } catch (error) {
    await stop();
    throw error;
  }
}

export type Server = Awaited<ReturnType<typeof startServer>>;

/** A company with projects, and a connection with agent guidance, as a real company has. */
export async function company(server: Server, label: string, projectNames: string[]) {
  const { api, db } = server;
  const c = await api<Json>(`${label} create company`, "POST", "/companies", { name: `Moved task ${label}` });
  const projects: Record<string, string> = {};
  for (const name of projectNames) projects[name] = (await api<Json>(`${label} create project`, "POST", `/companies/${c.id}/projects`, { name: `Project ${name}` })).id;
  const [app] = await db.execute<{ id: string }>(sql`insert into tool_applications (company_id, name, type) values (${c.id}, 'Guided app', 'rest_api') returning id`);
  await db.execute(sql`insert into tool_connections (company_id, application_id, name, uid, transport, status, enabled, agent_instructions)
    values (${c.id}, ${app!.id}, 'Connection with guidance', ${"guided-" + c.id.slice(0, 8)}, 'rest_api', 'active', true,
    ${JSON.stringify({ enabled: true, text: "Guidance for agents." })}::jsonb)`);
  const name = (id: string | null | undefined) => id == null ? "none" : Object.entries(projects).find(([, value]) => value === id)?.[0] ?? id;
  return { id: c.id as string, projects, name };
}

export async function processAgent(server: Server, companyId: string, name: string, script: string, maxConcurrentRuns = 1) {
  return (await server.api<Json>("create process agent", "POST", `/companies/${companyId}/agents`, { name, role: "engineer", adapterType: "process",
    adapterConfig: { command: "sh", args: ["-c", script], cwd: server.agentDir },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns } } })).id as string;
}

export async function nativeAgent(server: Server, companyId: string, name: string) {
  const id = (await server.api<Json>("create native agent", "POST", `/companies/${companyId}/agents`, { name, role: "engineer",
    adapterType: "paperclip_runner", adapterConfig: { provider: "codex", model: "test-model", lifecycleMode: "per_turn" },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } })).id as string;
  await until("agent setup", async () => { const row = await server.api<Json>("read agent", "GET", `/agents/${id}`);
    return row.status !== "paused" && row.status !== "pending_approval"; }, 300_000, 500);
  return id;
}

export type Run = { id: string; status: string; errorCode: string | null; error: string | null; retryOf: string | null; runtimeMode: string;
  stored: string | null; ledger: string | null | undefined; handedOff: boolean; prepared: boolean; firstTurnRun: string | null;
  wakeCommentIds: string[]; processLossRetries: number; scheduledRetryAt: string | null; createdAt: string };

export async function runsOf(server: Server, companyId: string, issueId: string): Promise<Run[]> {
  const rows = await server.db.execute<Json>(sql`select id, status, error_code, error, retry_of_run_id, runtime_mode, context_snapshot, usage_json,
    result_json, process_loss_retry_count, scheduled_retry_at, created_at from heartbeat_runs
    where company_id = ${companyId} and context_snapshot->>'issueId' = ${issueId} order by created_at, id`);
  return rows.map(r => {
    const context = (r.context_snapshot ?? {}) as Json, usage = (r.usage_json ?? {}) as Json;
    const ids = [...(Array.isArray(context.wakeCommentIds) ? context.wakeCommentIds : []), ...(context.wakeCommentId ? [context.wakeCommentId] : [])];
    return { id: r.id, status: r.status, errorCode: r.error_code, error: r.error ? String(r.error).slice(0, 120) : null,
      retryOf: r.retry_of_run_id ?? context.retryOfRunId ?? null, runtimeMode: r.runtime_mode, stored: context.projectId ?? null,
      ledger: usage.ledgerScope ? (usage.ledgerScope.projectId ?? null) : undefined, handedOff: Boolean(usage.budgetDispatch?.handedOffAt),
      prepared: Boolean(usage.ledgerScope), firstTurnRun: context.firstTurnQueuedInput?.runId ?? null, wakeCommentIds: [...new Set(ids as string[])],
      processLossRetries: Number(r.process_loss_retry_count ?? 0), scheduledRetryAt: r.scheduled_retry_at ? new Date(r.scheduled_retry_at).toISOString() : null,
      createdAt: new Date(r.created_at).toISOString() };
  });
}

export async function holdsOf(server: Server, companyId: string, runIds: string[]) {
  if (!runIds.length) return [];
  const rows = await server.db.execute<Json>(sql`select run_id, project_id, state from budget_reservations
    where company_id = ${companyId} and run_id in (${sql.join(runIds.map(id => sql`${id}::uuid`), sql`, `)})`);
  return rows.map(r => ({ run: r.run_id as string, project: (r.project_id ?? null) as string | null, state: r.state as string }));
}

/** The task's open cards for a person. An item that its agent owns is not one: a comment on a waiting task makes one for a moment, moved or not. */
export async function cardsOf(server: Server, companyId: string, issueId: string) {
  const rows = await server.db.execute<Json>(sql`select kind, status, owner_type from issue_recovery_actions
    where company_id = ${companyId} and source_issue_id = ${issueId} and status = 'active' and owner_type <> 'agent'`);
  return rows.map(r => ({ kind: r.kind as string, owner: r.owner_type as string }));
}

export async function task(server: Server, issueId: string) {
  return await server.api<Json>("read task", "GET", `/issues/${issueId}`);
}

/** Wait for one run to end; when it failed, also for the task's card or for its retry, whichever the server makes. */
export async function ended(server: Server, companyId: string, issueId: string, runId: string, timeoutMs = 240_000) {
  return await until(`run ${runId.slice(0, 8)} to end`, async () => {
    const run = (await runsOf(server, companyId, issueId)).find(r => r.id === runId);
    if (!run || !terminal.includes(run.status)) return null;
    if (run.status === "failed" && run.errorCode === "setup_failed" && !(await cardsOf(server, companyId, issueId)).length) return null;
    return run;
  }, timeoutMs);
}

/** The successor the server makes for a run (its retry), once it has ended. */
export async function successor(server: Server, companyId: string, issueId: string, runId: string, timeoutMs = 240_000) {
  const next = await until(`the successor of ${runId.slice(0, 8)}`, async () =>
    (await runsOf(server, companyId, issueId)).find(r => r.retryOf === runId), timeoutMs);
  return await ended(server, companyId, issueId, next.id, timeoutMs);
}

export const show = (name: (id: string | null | undefined) => string) => (run: Run) => ({ id: run.id.slice(0, 8), status: run.status,
  errorCode: run.errorCode, error: run.error, runtimeMode: run.runtimeMode, retryOf: run.retryOf?.slice(0, 8) ?? null,
  stored: name(run.stored), ledger: run.ledger === undefined ? "unprepared" : name(run.ledger), handedOff: run.handedOff,
  firstTurnRun: run.firstTurnRun?.slice(0, 8) ?? null, processLossRetries: run.processLossRetries, scheduledRetryAt: run.scheduledRetryAt });

export async function observe(server: Server, label: string, c: Awaited<ReturnType<typeof company>>, issueId: string, extra: Json = {}) {
  const runs = await runsOf(server, c.id, issueId);
  const holds = await holdsOf(server, c.id, runs.map(r => r.id));
  const t = await task(server, issueId);
  const observed = { case: label, runs: runs.map(show(c.name)),
    holds: holds.map(h => ({ run: h.run.slice(0, 8), project: c.name(h.project), state: h.state })),
    task: { identifier: t.identifier, status: t.status, project: c.name(t.projectId) }, cards: await cardsOf(server, c.id, issueId), ...extra };
  process.stdout.write(`OBS ${JSON.stringify(observed)}\n`);
  return { runs, holds, task: t, cards: observed.cards };
}

/** What is asked of a run that was prepared after its task moved: prepared under the task's project, held there,
 * no setup failure and no card. */
export function expectPreparedUnder(c: Awaited<ReturnType<typeof company>>, run: Run, holds: Array<{ run: string; project: string | null }>, project: string | null) {
  expect({ status: run.status, errorCode: run.errorCode, stored: c.name(run.stored), ledger: c.name(run.ledger ?? null) })
    .toEqual({ status: "succeeded", errorCode: null, stored: c.name(project), ledger: c.name(project) });
  expect(holds.filter(h => h.run === run.id).map(h => c.name(h.project))).toEqual([c.name(project)]);
}

