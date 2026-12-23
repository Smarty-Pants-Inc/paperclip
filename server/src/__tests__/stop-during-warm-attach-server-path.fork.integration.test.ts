import { afterAll, beforeAll, describe, expect } from "vitest";
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { randomBytes } from "node:crypto";
import { appendFileSync, chmodSync, copyFileSync, existsSync, mkdirSync, mkdtempSync, openSync, readdirSync, readFileSync, rmSync, watch, writeFileSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { defaultCapabilityRunnerdBinary } from "../vendor/paperclip-runner/index.js";
import { fakeCodexAppServer, realProcessIt } from "./helpers/native-restart.js";

// Fork. The real server, started as its own process from this checkout (authenticated mode, embedded PostgreSQL), with
// the real runner daemon and the repository's deterministic Codex protocol fixture as the provider. One made-up person
// signs in, makes a company and a warm agent, and drives everything through the server's HTTP routes.
//
// A warm agent finishes run 1; the person's second comment starts run 2, which hands run 1's live Runner to run 2 with
// `run.attach`. The person presses Stop on run 2 at a chosen point, waits until the stopped run's hold has settled, and
// sends a third comment. That comment must start a run: the stopped run's Runner is stopped, and its stop is proven,
// without waiting for the Runner's own 420-second reconnect grace.
//
// The Stop points are events, not timers:
// - before the claim: run 2 is still queued;
// - while `run.attach` is pending: the run 1 Runner's own durable control-plane state publishes `run.attach` / pending;
// - after the claim, before any attachment: run 2 is running and that state has no `run.attach` yet;
// - after run 2's first turn started: the provider received run 2's `turn/start`, and the provider command holds that turn
//   open until the Runner interrupts it.
// The third comment's run is the run that comment started (found by the comment's id), and it counts only once claimed:
// a record still queued behind the stopped run is not a start. The hang guard for that claim is far above a normal run
// and far below the Runner's 420 s grace.

const repoRoot = path.resolve(import.meta.dirname, "../../..");
const terminal = ["succeeded", "failed", "cancelled", "timed_out"];
const NEXT_RUN_GUARD_MS = 150_000;

/** One line per scenario on the test's output, and in the opt-in log folder when a person keeps one. */
function observe(scenario: string, observed: unknown): void {
  const line = `OBS ${scenario} ${JSON.stringify(observed)}`;
  console.log(line);
  const keep = process.env.PAPERCLIP_TEST_KEEP_LOGS_DIR;
  if (keep) appendFileSync(path.join(keep, "observations.log"), `${new Date().toISOString()} ${line}\n`);
}

let server: ChildProcess | null = null;
let work = "";
let base = "";
let home = "";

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

async function until<T>(description: string, check: () => Promise<T | null | undefined | false>, timeoutMs = 180_000): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = await check().catch(() => null);
    if (value) return value;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${description}`);
    await new Promise(resolve => setTimeout(resolve, 200));
  }
}

class Person {
  readonly cookies = new Map<string, string>();
  constructor(readonly name: string) {}
  async req<T = any>(method: string, url: string, body?: unknown): Promise<T> {
    const res = await fetch(`${base}${url}`, { method, headers: { "content-type": "application/json", origin: base,
      cookie: [...this.cookies].map(([key, value]) => `${key}=${value}`).join("; ") },
    body: body === undefined ? undefined : JSON.stringify(body) });
    for (const cookie of res.headers.getSetCookie()) {
      const [nameValue] = cookie.split(";");
      const index = nameValue!.indexOf("=");
      this.cookies.set(nameValue!.slice(0, index), nameValue!.slice(index + 1));
    }
    const text = await res.text();
    if (res.status >= 500) (globalThis as { saw500?: string[] }).saw500 = [...((globalThis as { saw500?: string[] }).saw500 ?? []), `${new Date().toISOString()} ${method} ${url}`];
    if (!res.ok) throw new Error(`${this.name} ${method} ${url} -> ${res.status} ${text.slice(0, 300)}`);
    return (text ? JSON.parse(text) : null) as T;
  }
}

/**
 * The provider command: the fixture with a state file per working directory, so a provider resumed for the same task
 * finds its conversation. While a HOLD file names a marker, the next
 * `turn/start` whose input carries that marker is held open as a live provider turn would be: the fixture's turn output
 * is kept back until the Runner interrupts the turn, and then passed on with the turn ended as interrupted.
 */
function writeProviderCommand(dir: string): string {
  const source = `#!${process.execPath}
const { spawn } = require("node:child_process");
const { appendFileSync, existsSync, readFileSync, rmSync } = require("node:fs");
const { createInterface } = require("node:readline");
const dir = ${JSON.stringify(dir)};
const log = (line) => appendFileSync(dir + "/provider.log", process.pid + " " + line + "\\n");
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ["--state-file", dir + "/state-" + require("node:crypto").createHash("sha256").update(process.cwd()).digest("hex").slice(0, 16) + ".json", "--durable-turn-ids",
  ...process.argv.slice(2)], { stdio: ["pipe", "pipe", "inherit"] });
log("cwd " + process.cwd());
let holding = false, held = [], heldMarker = "";
createInterface({ input: child.stdout }).on("line", (line) => {
  let frame = null; try { frame = JSON.parse(line); } catch {}
  // Answers to requests pass at once; only the turn's own notifications wait.
  if (holding && !(frame && frame.id !== undefined && frame.method === undefined)) { held.push(line); return; }
  process.stdout.write(line + "\\n");
});
createInterface({ input: process.stdin }).on("line", (line) => {
  let frame = null; try { frame = JSON.parse(line); } catch {}
  if (frame && frame.method) log("request " + frame.method);
  if (frame && frame.method === "turn/start" && existsSync(dir + "/HOLD")) {
    const marker = readFileSync(dir + "/HOLD", "utf8");
    if (marker && line.includes(marker)) { rmSync(dir + "/HOLD"); holding = true; heldMarker = marker; held = []; log("holding turn for " + marker); }
  }
  if (frame && frame.method === "turn/interrupt" && holding) {
    holding = false;
    process.stdout.write(JSON.stringify({ id: frame.id, result: { accepted: true } }) + "\\n");
    for (const h of held) {
      let f = null; try { f = JSON.parse(h); } catch {}
      if (f && f.method === "turn/completed" && f.params && f.params.turn) f.params.turn.status = "interrupted";
      process.stdout.write((f ? JSON.stringify(f) : h) + "\\n");
    }
    held = [];
    log("interrupted held turn for " + heldMarker);
    return;
  }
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

/** Every durable control-plane state file under the test's own Paperclip home. */
function controlPlaneStates(root: string): string[] {
  const found: string[] = [];
  const walk = (dir: string, depth: number) => {
    if (depth > 12) return;
    let entries: import("node:fs").Dirent[];
    try { entries = readdirSync(dir, { withFileTypes: true }); } catch { return; }
    for (const entry of entries) {
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) {
        if (entry.name === "node_modules" || entry.name === "db" || entry.name === "storage") continue;
        walk(full, depth + 1);
      } else if (entry.name === "control-plane-state.json" && path.basename(dir) === "control-plane") {
        found.push(full);
      }
    }
  };
  walk(root, 0);
  return found;
}

function readState(file: string): { identity?: { runId?: string }; commands?: Array<{ type: string; status: string }> } | null {
  try { return JSON.parse(readFileSync(file, "utf8")); } catch { return null; }
}

describe("a person's Stop during a warm Runner's pending attach does not leave their next message waiting, on the real server (fork)", () => {
  const sam = new Person("sam");
  let providerDir = "";
  let companyId = "", agentId = "", soloAgentId = "";
  const providerLog = () => existsSync(path.join(providerDir, "provider.log")) ? readFileSync(path.join(providerDir, "provider.log"), "utf8") : "";

  const createAgent = async (name: string, heartbeat: Record<string, unknown>) => {
    // The default lifecycle is warm: run 2 attaches to run 1's live Runner.
    const id = (await sam.req("POST", `/api/companies/${companyId}/agents`, { name, role: "engineer", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, ...heartbeat } } })).id as string;
    await until(`${name}'s setup`, async () => { const agent = await sam.req("GET", `/api/agents/${id}`);
      return agent.status !== "paused" && agent.status !== "pending_approval"; });
    return id;
  };

  beforeAll(async () => {
    if (!existsSync(defaultCapabilityRunnerdBinary()) || !existsSync(fakeCodexAppServer)) return;
    work = mkdtempSync(path.join(os.tmpdir(), "paperclip-warm-attach-stop-"));
    providerDir = path.join(work, "provider");
    home = path.join(work, "home");
    const instanceId = "warm-attach-stop", codexHome = path.join(work, "codex-home");
    for (const dir of [providerDir, codexHome]) mkdirSync(dir, { recursive: true });
    const instanceRoot = path.join(home, "instances", instanceId);
    const config = path.join(instanceRoot, "config.json");
    const port = await freePort();
    base = `http://127.0.0.1:${port}`;
    const secret = () => randomBytes(24).toString("hex");
    const env = { ...process.env, NODE_ENV: "test", PORT: String(port), PAPERCLIP_E2E_PORT: String(port), PAPERCLIP_HOME: home,
      PAPERCLIP_INSTANCE_ID: instanceId, PAPERCLIP_CONFIG: config,
      PAPERCLIP_E2E_BUILD_UI: "0", SERVE_UI: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false", PAPERCLIP_OPEN_ON_LISTEN: "false",
      PAPERCLIP_API_URL: base, PAPERCLIP_DEPLOYMENT_MODE: "authenticated", PAPERCLIP_DEPLOYMENT_EXPOSURE: "private",
      PAPERCLIP_BIND: "loopback", BETTER_AUTH_SECRET: secret(), PAPERCLIP_AGENT_JWT_SECRET: secret(),
      PAPERCLIP_DECISION_SIGNING_SECRET: secret(), PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: secret(), PAPERCLIP_TELEMETRY_DISABLED: "1",
      HEARTBEAT_SCHEDULER_INTERVAL_MS: "10000", PAPERCLIP_STOP_CODEX_COMMAND: writeProviderCommand(providerDir), CODEX_HOME: codexHome,
      OPENAI_API_KEY: "warm-attach-stop-fixture-key", PAPERCLIP_RUNNER_BINARY: defaultCapabilityRunnerdBinary(),
      NODE_OPTIONS: `${process.env.NODE_OPTIONS ?? ""} --import=${path.join(repoRoot, "tests/e2e/fixtures/composer-stop-codex-loader.mjs")}` };
    const logFile = openSync(path.join(work, "server.log"), "a");
    server = spawn(process.execPath, ["cli/node_modules/tsx/dist/cli.mjs", "tests/e2e/start-e2e-server.ts"],
      { cwd: repoRoot, detached: true, stdio: ["ignore", logFile, logFile], env });
    await until("the server's health route", async () => (await fetch(`${base}/api/health`)).ok, 300_000);

    await sam.req("POST", "/api/auth/sign-up/email", { name: "Sam Example", email: "sam@example.test", password: "sam-made-up-password" });
    await sam.req("POST", "/api/bootstrap/claim", {});
    const settings = await sam.req("GET", "/api/instance/settings/experimental");
    await sam.req("PATCH", "/api/instance/settings/experimental", { ...settings, enableNativeRunner: true });
    companyId = (await sam.req("POST", "/api/companies", { name: "Made-up company" })).id;
    agentId = await createAgent("Relay", {});
    // One run at a time: a second task's live turn keeps this agent's next run queued, before any claim.
    soloAgentId = await createAgent("Solo", { maxConcurrentRuns: 1 });
  }, 600_000);

  afterAll(async () => {
    if (server?.pid) {
      const exited = new Promise(resolve => server!.once("exit", resolve));
      try { process.kill(-server.pid, "SIGTERM"); } catch { /* already gone */ }
      await exited;
    }
    if (work) {
      // A Runner is spawned in its own process group and outlives its server; stop every process of this test's home.
      try {
        for (const line of execFileSync("ps", ["-eo", "pid=,args="], { encoding: "utf8" }).split("\n")) {
          const match = /^\s*(\d+)\s+(.*)$/.exec(line);
          if (match && match[2]!.includes(work)) { try { process.kill(Number(match[1]), "SIGKILL"); } catch { /* gone */ } }
        }
      } catch { /* ps unavailable */ }
      // Opt-in, for a person reading a run by hand: keep the server's and the provider's logs.
      const saw500 = (globalThis as { saw500?: string[] }).saw500;
      if (saw500) try {
        const all = readFileSync(path.join(work, "server.log"), "utf8").split("\n");
        process.stdout.write(`SRV500 ${saw500.join(" | ")} lines=${all.length}\n`);
        const want = new Set<number>();
        all.forEach((line, i) => { if (/ERROR|WARN|"level":(40|50)|PostgresError|deadlock|could not serialize| 500 /.test(line)) for (let n = Math.max(0, i - 2); n < Math.min(all.length, i + 45); n++) want.add(n); });
        for (const n of [...want].sort((x, y) => x - y).slice(-900)) process.stdout.write(`SRVLOG ${n} ${all[n]!.slice(0, 500)}\n`);
      } catch (error) { process.stdout.write(`SRV500 no log ${String(error)}\n`); }
      const keep = process.env.PAPERCLIP_TEST_KEEP_LOGS_DIR;
      if (keep) for (const name of ["server.log", "provider/provider.log"]) {
        if (existsSync(path.join(work, name))) copyFileSync(path.join(work, name), path.join(keep, `${path.basename(work)}-${path.basename(name)}`));
      }
      // The runner leaves some of its directories read-only; make them writable so the whole folder can go.
      execFileSync("chmod", ["-R", "u+rwX", work]);
      rmSync(work, { recursive: true, force: true });
    }
  }, 120_000);

  type RunRow = { runId: string; status: string; createdAt: string; startedAt: string | null };
  const runsOf = async (taskId: string) => (await sam.req<RunRow[]>("GET", `/api/issues/${taskId}/runs`));
  const run = (id: string) => sam.req("GET", `/api/heartbeat-runs/${id}`);
  const finished = (taskId: string, runId: string) => until(`run ${runId} to finish`, async () => {
    const row = (await runsOf(taskId)).find(r => r.runId === runId);
    return row && terminal.includes(row.status) ? run(runId) : null;
  });
  const comment = (taskId: string, body: string) => sam.req("POST", `/api/issues/${taskId}/comments`, { body });
  const task = async (title: string, assignee = agentId) => (await sam.req("POST", `/api/companies/${companyId}/issues`, { title,
    description: "Answer the made-up question.", assigneeAgentId: assignee, status: "backlog" })).id as string;

  /** Run 1 on a new task, finished; then the second comment. */
  async function secondRun(title: string, secondBody: string, assignee = agentId, beforeSecond?: () => Promise<void>) {
    const taskId = await task(title, assignee);
    await comment(taskId, "Please answer.");
    const first = await until("run 1", async () => (await runsOf(taskId))[0]);
    const firstDone = await finished(taskId, first.runId);
    const before = new Set((await runsOf(taskId)).map(r => r.runId));
    await beforeSecond?.();
    await comment(taskId, secondBody);
    return { taskId, firstDone, before };
  }

  /**
   * The stopped run's hold settles, then the third comment: the run that comment started once it is claimed, or none
   * at the guard. Two times, both the server's own and counted from the comment's creation: when that run's record
   * appeared (queue admission) and when it was claimed (`startedAt`).
   */
  async function thirdComment(taskId: string, secondRunId: string) {
    const stopped = await finished(taskId, secondRunId);
    await until("the stopped run's hold to settle", async () => {
      const actions = await sam.req<any>("GET", `/api/issues/${taskId}/recovery-actions`);
      const list: any[] = Array.isArray(actions) ? actions : actions?.actions ?? actions?.items ?? [];
      return !list.some(action => action.status === "active" || action.state === "active");
    });
    const posted = await comment(taskId, "And the last thing.");
    const runsOfComment = () => sam.req<RunRow[]>("GET", `/api/issues/${taskId}/runs?requestCommentIds=${posted.id}`);
    let claimed: RunRow | null = null;
    try {
      claimed = await until("the third comment's run to be claimed", async () => (await runsOfComment()).find(r => r.startedAt),
        NEXT_RUN_GUARD_MS);
    } catch { claimed = null; }
    const record = claimed ?? (await runsOfComment())[0] ?? null;
    const sentAt = Date.parse(posted.createdAt);
    const timing = { recordAfterMs: record ? Date.parse(record.createdAt) - sentAt : null,
      claimedAfterMs: claimed?.startedAt ? Date.parse(claimed.startedAt) - sentAt : null,
      atGuard: claimed ? null : record?.status ?? "no record" };
    const thirdDone = claimed ? await finished(taskId, claimed.runId) : null;
    return { stopped, third: thirdDone, timing, trace: await stoppedRunTrace(taskId, secondRunId) };
  }

  /** What a person can still read about the stopped run: its run record, events, log and the task's comments. */
  async function stoppedRunTrace(taskId: string, runId: string) {
    const record = await run(runId);
    const events = await sam.req<Array<{ eventType?: string }>>("GET", `/api/heartbeat-runs/${runId}/events`);
    const log = await sam.req<any>("GET", `/api/heartbeat-runs/${runId}/log`).then(() => true, () => false);
    const comments = await sam.req<Array<{ body: string }>>("GET", `/api/issues/${taskId}/comments`);
    return { status: record.status, finished: Boolean(record.finishedAt), logRef: Boolean(record.logRef), events: events.length > 0,
      logReadable: log, personComments: comments.filter(c => ["Please answer.", "And the last thing."].includes(c.body)).length };
  }

  /** A new task's first run on this agent: its final status, or "none" at the guard. */
  async function freshTaskRun(assignee: string, title: string): Promise<string> {
    const taskId = await task(title, assignee);
    await comment(taskId, "Please answer.");
    try {
      const first = await until(`a run on ${title}`, async () => (await runsOf(taskId))[0], NEXT_RUN_GUARD_MS);
      return String((await finished(taskId, first.runId)).status);
    } catch { return "none"; }
  }

  /** Stop run 2 when `when` first answers; returns run 2's id and what the trigger saw. */
  async function stopSecondRunWhen(taskId: string, before: Set<string>, when: (secondRunId: string) => Promise<string | null>) {
    const deadline = Date.now() + 120_000;
    let second: string | null = null;
    for (;;) {
      if (Date.now() > deadline) throw new Error("run 2 never reached its Stop point");
      if (!second) second = (await runsOf(taskId)).find(r => !before.has(r.runId))?.runId ?? null;
      if (second) {
        const seen = await when(second);
        if (seen) {
          await sam.req("POST", `/api/heartbeat-runs/${second}/cancel`, {});
          return { secondRunId: second, seen };
        }
      }
      await new Promise(resolve => setImmediate(resolve));
    }
  }

  /** The run 1 Runner's durable control-plane state, found by its identity. */
  function stateOfRun(runId: string): string | null {
    for (const file of controlPlaneStates(home)) if (readState(file)?.identity?.runId === runId) return file;
    return null;
  }

  /** Resolves when the file's latest command is `run.attach` / pending, reading it on each change its directory reports. */
  function attachPending(file: string, timeoutMs = 60_000): Promise<boolean> {
    const latestIsPendingAttach = () => {
      const latest = readState(file)?.commands?.at(-1);
      return latest?.type === "run.attach" && latest.status === "pending";
    };
    if (latestIsPendingAttach()) return Promise.resolve(true);
    return new Promise<boolean>((resolve) => {
      const watcher = watch(path.dirname(file), () => { if (latestIsPendingAttach()) { cleanup(); resolve(true); } });
      const guard = setTimeout(() => { cleanup(); resolve(false); }, timeoutMs);
      const cleanup = () => { watcher.close(); clearTimeout(guard); };
    });
  }

  /** Whether the Runner's saved control-plane state ever queued an attachment of this run. */
  function attachmentQueuedFor(file: string, runId: string): boolean {
    const commands = (readState(file)?.commands ?? []) as Array<{ type: string; payload?: any }>;
    return commands.some(command => command.type === "run.attach" && command.payload?.paperclipNextAuthority?.identity?.runId === runId);
  }

  realProcessIt("Stop while run 2's warm run.attach is pending: the next comment starts a run", async () => {
    const { taskId, firstDone, before } = await secondRun("Made-up question A", "One more thing.");
    const stateFile = await until("run 1's durable control-plane state", async () => stateOfRun(firstDone.id), 30_000);
    const pending = attachPending(stateFile);
    const { secondRunId } = await stopSecondRunWhen(taskId, before, async () => (await pending) ? "run.attach pending" : null);
    const stoppedRun = await run(secondRunId);
    const result = await thirdComment(taskId, secondRunId);
    // Whatever happened to this task's message, it stays on this task: the same agent and a newly made agent each
    // still run a new task on this server.
    const otherTasks = { sameAgent: await freshTaskRun(agentId, "Made-up question A2"),
      newAgent: await freshTaskRun(await createAgent("Relay Two", {}), "Made-up question A3") };
    const observed = { stopped: result.stopped.status, thirdRun: result.third?.status ?? "none", thirdError: result.third?.errorCode ?? null,
      runnerOfRun1: stoppedRun.processPid !== null && stoppedRun.processPid === firstDone.processPid, trace: result.trace, otherTasks };
    observe("pending-attach", { ...observed, ...result.timing });
    expect(observed).toEqual({ stopped: "cancelled", thirdRun: "succeeded", thirdError: null, runnerOfRun1: true,
      trace: { status: "cancelled", finished: true, logRef: true, events: true, logReadable: true, personComments: 2 },
      otherTasks: { sameAgent: "succeeded", newAgent: "succeeded" } });
  }, 600_000);

  realProcessIt("control: Stop before the claim, while run 2 is still queued: the next comment starts a run", async () => {
    // Solo runs one run at a time: a live, held turn on another of its tasks keeps run 2 queued, before any claim.
    const busyTask = await task("Made-up busy task", soloAgentId);
    const { taskId, before } = await secondRun("Made-up question B", "One more thing.", soloAgentId, async () => {
      writeFileSync(path.join(providerDir, "HOLD"), "Keep this one open.");
      await comment(busyTask, "Keep this one open.");
      await until("the busy turn to be held", async () => providerLog().includes("holding turn for Keep this one open."));
    });
    const { secondRunId, seen } = await stopSecondRunWhen(taskId, before, async (id) => String((await run(id)).status));
    const busyRun = (await runsOf(busyTask))[0]!;
    await sam.req("POST", `/api/heartbeat-runs/${busyRun.runId}/cancel`, {});
    await finished(busyTask, busyRun.runId);
    const result = await thirdComment(taskId, secondRunId);
    const observed = { stoppedWhile: seen, stopped: result.stopped.status, thirdRun: result.third?.status ?? "none",
      thirdError: result.third?.errorCode ?? null, trace: result.trace };
    observe("before-claim", { ...observed, ...result.timing });
    expect(observed).toEqual({ stoppedWhile: "queued", stopped: "cancelled", thirdRun: "succeeded", thirdError: null,
      trace: { status: "cancelled", finished: true, logRef: false, events: true, logReadable: false, personComments: 2 } });
  }, 600_000);

  realProcessIt("control: Stop after the claim, before any attachment is queued: the next comment starts a run", async () => {
    const { taskId, firstDone, before } = await secondRun("Made-up question C", "One more thing.");
    const stateFile = await until("run 1's durable control-plane state", async () => stateOfRun(firstDone.id), 30_000);
    const { secondRunId } = await stopSecondRunWhen(taskId, before, async (id) =>
      (await run(id)).status === "running" && !attachmentQueuedFor(stateFile, id) ? "claimed" : null);
    const result = await thirdComment(taskId, secondRunId);
    const observed = { attachmentQueued: attachmentQueuedFor(stateFile, secondRunId), stopped: result.stopped.status,
      thirdRun: result.third?.status ?? "none", thirdError: result.third?.errorCode ?? null, trace: result.trace };
    observe("after-claim", { ...observed, ...result.timing });
    expect(observed).toEqual({ attachmentQueued: false, stopped: "cancelled", thirdRun: "succeeded", thirdError: null,
      trace: { status: "cancelled", finished: true, logRef: false, events: true, logReadable: false, personComments: 2 } });
  }, 600_000);

  realProcessIt("control: Stop after run 2's first turn started: the next comment starts a run", async () => {
    const marker = "Hold the second turn.";
    const { taskId, before } = await secondRun("Made-up question D", marker, agentId, async () => {
      writeFileSync(path.join(providerDir, "HOLD"), marker);
    });
    const { secondRunId } = await stopSecondRunWhen(taskId, before, async () =>
      providerLog().includes(`holding turn for ${marker}`) ? "turn started" : null);
    const result = await thirdComment(taskId, secondRunId);
    // This case's own held turn: the interrupt line names its marker, so another case's interrupt cannot answer for it.
    const observed = { interrupted: providerLog().includes(`interrupted held turn for ${marker}`), stopped: result.stopped.status,
      thirdRun: result.third?.status ?? "none", thirdError: result.third?.errorCode ?? null, trace: result.trace };
    observe("after-turn-start", { ...observed, ...result.timing });
    expect(observed).toEqual({ interrupted: true, stopped: "cancelled", thirdRun: "succeeded", thirdError: null,
      trace: { status: "cancelled", finished: true, logRef: true, events: true, logReadable: true, personComments: 2 } });
  }, 600_000);
});
