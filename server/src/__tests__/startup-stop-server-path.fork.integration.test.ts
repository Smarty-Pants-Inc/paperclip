import { afterAll, beforeAll, describe, expect } from "vitest";
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { randomBytes } from "node:crypto";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, openSync, readdirSync, readFileSync, readlinkSync, rmSync, writeFileSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import { createDb, heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";
import { defaultCapabilityRunnerdBinary } from "../vendor/paperclip-runner/index.js";
import { fakeCodexAppServer, realProcessIt } from "./helpers/native-restart.js";

// Fork. The real server, started as its own process from this checkout (authenticated mode, its own disposable database), with
// the real runner daemon and the repository's deterministic Codex protocol fixture as the provider. Made-up people sign
// in and drive everything through the server's HTTP routes, as people would:
// - a task's first run ends (the agent keeps a warm Runner, as by default); Avery comments, and presses Stop while the
//   run that comment started is still starting, before the executor claims it;
// - once the stopped run's hold has settled, Avery comments again: that comment's run continues the same conversation
//   (the first run's session, the provider's thread resumed, no "New session" line).
// Controls: (b) a Stop after the turn started, and (c) a Stop while starting followed by another person's comment.
// Where the Stop lands is read, not timed: the test reads the run's coordinator row in the server's own database (read
// only) and holds that row, so the executor's claim waits, until the Stop is recorded.

const repoRoot = path.resolve(import.meta.dirname, "../../..");
const terminal = ["succeeded", "failed", "cancelled", "timed_out"];
const providerWork = /^(harness|session|turn|item|provider)\./;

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

async function until<T>(description: string, check: () => Promise<T | null | undefined | false>, timeoutMs = 180_000, pauseMs = 200): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = await check().catch(() => null);
    if (value) return value;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${description}`);
    await new Promise(resolve => setTimeout(resolve, pauseMs));
  }
}

/** The provider command: the fixture, logging each request, that can hold one turn open. */
function writeProviderCommand(dir: string): string {
  const source = `#!${process.execPath}
const { spawn } = require("node:child_process");
const { appendFileSync, existsSync, rmSync } = require("node:fs");
const { createInterface } = require("node:readline");
const dir = ${JSON.stringify(dir)};
const log = (line) => appendFileSync(dir + "/provider.log", process.pid + " " + line + "\\n");
// A provider started while the file HOLD exists keeps its turn open until the Runner interrupts it.
const hold = existsSync(dir + "/HOLD");
if (hold) { rmSync(dir + "/HOLD"); log("holds its turn"); }
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ["--state-file", dir + "/state.json", "--durable-turn-ids", ...(hold ? ["--hold-turn"] : []),
  ...process.argv.slice(2)],
  { stdio: ["pipe", "pipe", "inherit"] });
createInterface({ input: child.stdout }).on("line", (line) => process.stdout.write(line + "\\n"));
createInterface({ input: process.stdin }).on("line", (line) => {
  let frame = null; try { frame = JSON.parse(line); } catch {}
  if (frame && frame.method) log("request " + frame.method);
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

/** A signed-in person's own cookies. Each call names a fixed label; a failure reports only that label and the HTTP
 * status, never the path (which can hold an invite token), a cookie or the answer's body. */
let serverLogPath = "";
/** The server's own last lines, for a 500 that names no cause. It answers first and writes the error after that, so this reads
 * until the refused request stands in the log and nothing more is being written; the polling reads are left out. */
async function serverLogTail(): Promise<string> {
  const read = () => { try { return readFileSync(serverLogPath, "utf8"); } catch { return ""; } };
  const end = Date.now() + 5_000;
  let text = read(), before = "";
  while (Date.now() < end && (text !== before || !/\b(?:GET|POST|PUT|PATCH|DELETE) \S+ 500\b/.test(text))) {
    before = text;
    await new Promise(resolve => setTimeout(resolve, 100));
    text = read();
  }
  return `\nserver.log ends:\n${text.split("\n").filter(line => !/INFO: GET \S+ (?:200|304)\s*$/.test(line)).slice(-80).join("\n")}`;
}

function client(base: string, name: string) {
  const cookies = new Map<string, string>();
  return async function req<T = any>(label: string, method: string, url: string, body?: unknown): Promise<T> {
    let res: Response;
    try {
      res = await fetch(`${base}${url}`, { method, headers: { "content-type": "application/json", origin: base,
        cookie: [...cookies].map(([key, value]) => `${key}=${value}`).join("; ") },
      body: body === undefined ? undefined : JSON.stringify(body) });
    } catch {
      throw new Error(`${name} ${label} -> no answer`);
    }
    for (const cookie of res.headers.getSetCookie()) {
      const [setting] = cookie.split(";");
      const index = setting!.indexOf("=");
      cookies.set(setting!.slice(0, index), setting!.slice(index + 1));
    }
    const text = await res.text().catch(() => null);
    if (!res.ok || text === null) throw new Error(`${name} ${label} -> ${res.status}${res.status >= 500 ? await serverLogTail() : ""}`);
    try {
      return (text ? JSON.parse(text) : null) as T;
    } catch {
      throw new Error(`${name} ${label} -> ${res.status}, an answer that is not JSON`);
    }
  };
}

/** The token at the end of an invite link; a link that cannot be read is reported without its text. */
function inviteToken(link: string | undefined, base: string): string {
  try {
    return new URL(link!, base).pathname.split("/").at(-1)!;
  } catch {
    throw new Error("the invite link cannot be read");
  }
}

/** One server, with its own home, database and provider; Avery's company, Blake as a member, and two agents. */
async function startServer() {
  const work = mkdtempSync(path.join(os.tmpdir(), "paperclip-startup-stop-server-"));
  const providerDir = path.join(work, "provider"), tmp = path.join(work, "tmp");
  const home = path.join(work, "home"), instanceId = "startup-stop-server", codexHome = path.join(work, "codex-home");
  for (const dir of [providerDir, codexHome, tmp]) mkdirSync(dir, { recursive: true });
  const config = path.join(home, "instances", instanceId, "config.json");
  const port = await freePort();
  const base = `http://127.0.0.1:${port}`;
  const secret = () => randomBytes(24).toString("hex");
  const env = { ...process.env, NODE_ENV: "test", TMPDIR: tmp, PORT: String(port), PAPERCLIP_E2E_PORT: String(port), PAPERCLIP_HOME: home,
    PAPERCLIP_INSTANCE_ID: instanceId, PAPERCLIP_CONFIG: config,
    PAPERCLIP_E2E_BUILD_UI: "0", SERVE_UI: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false", PAPERCLIP_OPEN_ON_LISTEN: "false",
    PAPERCLIP_API_URL: base, PAPERCLIP_DEPLOYMENT_MODE: "authenticated", PAPERCLIP_DEPLOYMENT_EXPOSURE: "private",
    PAPERCLIP_BIND: "loopback", BETTER_AUTH_SECRET: secret(), PAPERCLIP_AGENT_JWT_SECRET: secret(),
    PAPERCLIP_DECISION_SIGNING_SECRET: secret(), PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: secret(), PAPERCLIP_TELEMETRY_DISABLED: "1",
    HEARTBEAT_SCHEDULER_INTERVAL_MS: "10000", PAPERCLIP_STOP_CODEX_COMMAND: writeProviderCommand(providerDir), CODEX_HOME: codexHome,
    OPENAI_API_KEY: "made-up-fixture-key", PAPERCLIP_RUNNER_BINARY: defaultCapabilityRunnerdBinary(),
    NODE_OPTIONS: `${process.env.NODE_OPTIONS ?? ""} --import=${path.join(repoRoot, "tests/e2e/fixtures/composer-stop-codex-loader.mjs")}` };
  const serverLog = serverLogPath = path.join(work, "server.log");
  const child = spawn(process.execPath, ["cli/node_modules/tsx/dist/cli.mjs", "tests/e2e/start-e2e-server.ts"],
    { cwd: repoRoot, detached: true, stdio: ["ignore", openSync(serverLog, "a"), openSync(serverLog, "a")], env });
  // Recorded from the spawn on, so teardown never waits for an exit that already happened (a server that failed to start).
  const exited = new Promise<void>(resolve => child.once("exit", () => resolve()));
  const exitedWithin = (ms: number) => new Promise<boolean>(resolve => {
    const timer = setTimeout(() => resolve(false), ms);
    void exited.then(() => { clearTimeout(timer); resolve(true); });
  });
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
      // A Runner can outlive its server; end every process still running from this server's folders.
      for (const entry of readdirSync("/proc")) {
        if (!/^\d+$/.test(entry) || Number(entry) === process.pid) continue;
        try {
          if (readFileSync(`/proc/${entry}/cmdline`, "utf8").includes(work) && !readlinkSync(`/proc/${entry}/exe`).endsWith("/bash"))
            process.kill(Number(entry), "SIGTERM");
        } catch { /* gone */ }
      }
    } finally {
      // The runner leaves some of its directories read-only; make them writable so the whole folder can go.
      try { execFileSync("chmod", ["-R", "u+rwX", work], { stdio: "ignore" }); } catch { /* removed below as far as it can be */ }
      rmSync(work, { recursive: true, force: true });
    }
  }
  let db: ReturnType<typeof createDb> | undefined;
  try {
    await until("the server's health route", async () => (await fetch(`${base}/api/health`)).ok, 300_000);
    // The server's own database, read only. The start script writes its address into the server's config file before
    // the server starts, in every mode: its embedded database, or a disposable database on PAPERCLIP_TEST_POSTGRES_ADMIN_URL.
    const connectionString = (JSON.parse(readFileSync(config, "utf8")) as { database?: { connectionString?: unknown } })
      .database?.connectionString;
    if (typeof connectionString !== "string") throw new Error("the server's config file names no database");
    db = createDb(connectionString);

    const avery = client(base, "avery"), blake = client(base, "blake");
    await avery("sign up", "POST", "/api/auth/sign-up/email", { name: "Avery Example", email: "avery@example.test",
      password: "avery-made-up-password" });
    await blake("sign up", "POST", "/api/auth/sign-up/email", { name: "Blake Example", email: "blake@example.test",
      password: "blake-made-up-password" });
    // The script prints the bootstrap invite link: keep its output (and its error output) out of any failure message.
    let bootstrap: string;
    try {
      bootstrap = execFileSync("pnpm", ["--filter", "@paperclipai/db", "exec", "tsx", "scripts/create-auth-bootstrap-invite.ts", "--config",
        config, "--base-url", base], { cwd: repoRoot, encoding: "utf8", stdio: ["ignore", "pipe", "pipe"] });
    } catch (error) {
      throw new Error(`the bootstrap invite script failed, exit status ${(error as { status?: number | null }).status ?? "none"}`);
    }
    const bootstrapUrl = bootstrap.split(/\s+/).find(part => part.startsWith("http"));
    await avery("accept bootstrap invite", "POST", `/api/invites/${inviteToken(bootstrapUrl, base)}/accept`, { requestType: "human" });
    const companyId = (await avery("create company", "POST", "/api/companies", { name: "Made-up company" })).id as string;
    const invite = await avery("create invite", "POST", `/api/companies/${companyId}/invites`, { allowedJoinTypes: "human",
      humanRole: "operator" });
    await blake("accept invite", "POST", `/api/invites/${inviteToken(invite.inviteUrl, base)}/accept`, { requestType: "human" });
    const agent = async (name: string, lifecycleMode: "warm" | "per_turn") => {
      const id = (await avery("create agent", "POST", `/api/companies/${companyId}/agents`, { name, role: "engineer",
        adapterType: "paperclip_runner", adapterConfig: { provider: "codex", model: "test-model", lifecycleMode } })).id as string;
      // Agent setup runs its own provider turn first.
      await until("agent setup", async () => { const row = await avery("read agent", "GET", `/api/agents/${id}`);
        return row.status !== "paused" && row.status !== "pending_approval"; });
      return id;
    };
    const agents = { warm: await agent("Worker", "warm"), perTurn: await agent("Worker per turn", "per_turn") };
    const providerLog = () => existsSync(path.join(providerDir, "provider.log")) ? readFileSync(path.join(providerDir, "provider.log"), "utf8") : "";
    return { avery, blake, db, companyId, agents, providerDir, providerLog, stop };
  } catch (error) {
    await stop();
    throw error;
  }
}

type Server = Awaited<ReturnType<typeof startServer>>;
type Case = "own_before_claim" | "after_turn_started" | "other_person_before_claim";

/** One try on a new task: its first run; Avery's comment; Avery's Stop (before the executor's claim, or after the turn
 * started); then, once the stopped run's hold has settled, the next comment (Avery's, or Blake's) and its run. */
async function stopThenComment(server: Server, kind: Case) {
  const { avery, blake, db, companyId, agents, providerDir, providerLog } = server;
  const runsOf = async (taskId: string) => (await avery<Array<{ runId: string; status: string }>>("list task runs", "GET",
    `/api/issues/${taskId}/runs`));
  const run = (id: string) => avery("read run", "GET", `/api/heartbeat-runs/${id}`);
  const finished = (taskId: string, runId: string) => until("a run to finish", async () => {
    const row = (await runsOf(taskId)).find(r => r.runId === runId);
    return row && terminal.includes(row.status) && !(await runsOf(taskId)).some(r => ["queued", "running"].includes(r.status)) ? run(runId) : null;
  });
  const nextRun = (taskId: string, before: Set<string>) => until("the comment's run", async () =>
    (await runsOf(taskId)).find(r => !before.has(r.runId)), 120_000, 50);
  const coordinator = async (runId: string) => (await db.select({ attempt: nativeRunFinalizations.attempt, boot: nativeRunFinalizations.controllerBootId })
    .from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0] ?? null;
  const newSessionLines = async (taskId: string) => (await avery<Array<{ presentation?: { kind?: string } | null; body: string }>>(
    "list comments", "GET", `/api/issues/${taskId}/comments`)).filter(c => c.presentation?.kind === "system_notice" && c.body.startsWith("New session")).length;

  const agentId = kind === "after_turn_started" ? agents.perTurn : agents.warm;
  const taskId = (await avery("create task", "POST", `/api/companies/${companyId}/issues`, { title: "Check the March report",
    description: "Read the made-up March report.", assigneeAgentId: agentId, status: "todo" })).id as string;
  const first = await finished(taskId, (await until("the first run", async () => (await runsOf(taskId))[0])).runId);
  const known = new Set((await runsOf(taskId)).map(r => r.runId));
  if (kind === "after_turn_started") writeFileSync(path.join(providerDir, "HOLD"), "");
  await avery("post comment", "POST", `/api/issues/${taskId}/comments`, { body: "Check April too." });
  const second = await nextRun(taskId, known);
  let atStop: { attempt: number; boot: boolean };
  if (kind === "after_turn_started") {
    await until("the run's turn to start and be held", async () => providerLog().includes("holds its turn")
      && (await avery<Array<{ eventType: string }>>("read run events", "GET", `/api/heartbeat-runs/${second.runId}/events?limit=1000`))
        .some(event => event.eventType === "turn.started"));
    const row = await coordinator(second.runId);
    atStop = { attempt: row?.attempt ?? 0, boot: Boolean(row?.boot) };
    await avery("press Stop", "POST", `/api/heartbeat-runs/${second.runId}/cancel`, {});
  } else {
    // Hold the run's coordinator row from the moment it exists: the executor's claim waits on it until the Stop is recorded.
    await until("the run's coordinator row", () => coordinator(second.runId), 60_000, 5);
    let answer: Promise<unknown> = Promise.resolve();
    atStop = await db.transaction(async tx => {
      const [locked] = await tx.select({ attempt: nativeRunFinalizations.attempt, boot: nativeRunFinalizations.controllerBootId })
        .from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, second.runId)).for("update");
      answer = avery("press Stop", "POST", `/api/heartbeat-runs/${second.runId}/cancel`, {});
      await until("the Stop recorded on the starting run", async () =>
        (await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, second.runId)))[0]?.result
          ?.startupCancellation != null, 30_000, 20);
      return { attempt: locked!.attempt, boot: Boolean(locked!.boot) };
    });
    await answer;
  }
  const stopped = await finished(taskId, second.runId);
  const events = await avery<Array<{ eventType: string }>>("read run events", "GET", `/api/heartbeat-runs/${second.runId}/events?limit=1000`);
  const result = stopped.resultJson ?? {};
  await until("the stopped run's hold to settle", async () =>
    (await avery<{ active: unknown }>("read recovery actions", "GET", `/api/issues/${taskId}/recovery-actions`)).active === null, 120_000);
  const afterStop = new Set((await runsOf(taskId)).map(r => r.runId));
  const logBefore = providerLog().length;
  await (kind === "other_person_before_claim" ? blake : avery)("post comment", "POST", `/api/issues/${taskId}/comments`,
    { body: "Only April, please." });
  const third = await finished(taskId, (await nextRun(taskId, afterStop)).runId);
  return {
    kind,
    stopped: { atStop, status: stopped.status, startupCancellation: Boolean(result.startupCancellation),
      dispatched: result.nativeCancellation?.dispatched, firstTurnReserved: result.firstTurnDispatchCommitted === true,
      providerWork: events.some(event => providerWork.test(event.eventType)) },
    next: { status: third.status, explicitContinuation: third.contextSnapshot?.explicitUserContinuation?.previousRunId === second.runId,
      forceFreshSession: third.contextSnapshot?.forceFreshSession === true, sameNativeSession: third.nativeSessionId === first.nativeSessionId,
      sessionIdBeforeIsPrevious: Boolean(first.sessionIdAfter) && third.sessionIdBefore === first.sessionIdAfter,
      providerCalls: providerLog().slice(logBefore).split("\n").filter(line => /request thread\/(start|resume)/.test(line))
        .map(line => line.replace(/^\d+ request /, "")),
      newSessionLines: await newSessionLines(taskId) },
  };
}

describe("a person's Stop while a run is still starting keeps that person's conversation, on the real server (fork)", () => {
  let server: Server | null = null;
  beforeAll(async () => {
    if (existsSync(defaultCapabilityRunnerdBinary()) && existsSync(fakeCodexAppServer)) server = await startServer();
  }, 600_000);
  afterAll(async () => { await server?.stop(); }, 120_000);
  const observe = async (kind: Case) => {
    const observed = await stopThenComment(server!, kind);
    process.stdout.write(`OBS ${JSON.stringify(observed)}\n`);
    return observed;
  };
  const beforeClaim = { atStop: { attempt: 0, boot: false }, status: "cancelled", startupCancellation: true, dispatched: false,
    firstTurnReserved: false, providerWork: false };

  realProcessIt("(a) after Avery's Stop before the executor's claim, Avery's next comment continues the same conversation", async () => {
    const observed = await observe("own_before_claim");
    expect(observed.stopped).toEqual(beforeClaim);
    expect(observed.next).toEqual({ status: "succeeded", explicitContinuation: true, forceFreshSession: false, sameNativeSession: true,
      sessionIdBeforeIsPrevious: true, providerCalls: ["thread/resume"], newSessionLines: 0 });
  }, 900_000);

  realProcessIt("(b) control: after Avery's Stop after the turn started, Avery's next comment is an ordinary one", async () => {
    const observed = await observe("after_turn_started");
    expect(observed.stopped).toMatchObject({ status: "cancelled", firstTurnReserved: true, providerWork: true });
    expect(observed.next).toEqual({ status: "succeeded", explicitContinuation: false, forceFreshSession: false, sameNativeSession: true,
      sessionIdBeforeIsPrevious: true, providerCalls: ["thread/resume"], newSessionLines: 0 });
  }, 900_000);

  realProcessIt("(c) control: after Avery's Stop before the executor's claim, Blake's next comment still starts a new conversation", async () => {
    const observed = await observe("other_person_before_claim");
    expect(observed.stopped).toEqual(beforeClaim);
    expect(observed.next).toEqual({ status: "succeeded", explicitContinuation: true, forceFreshSession: true, sameNativeSession: false,
      sessionIdBeforeIsPrevious: false, providerCalls: ["thread/start"], newSessionLines: 1 });
  }, 900_000);
});
