import { afterAll, beforeAll, describe, expect } from "vitest";
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { randomBytes } from "node:crypto";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, openSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { defaultCapabilityRunnerdBinary } from "../vendor/paperclip-runner/index.js";
import { fakeCodexAppServer, realProcessIt } from "./helpers/native-restart.js";

// Fork. The real server, started as its own process from this checkout (authenticated mode, embedded PostgreSQL), with
// the real runner daemon and the repository's deterministic Codex protocol fixture as the provider. Two made-up people
// sign in. Sam makes the company and its tasks; the agent runs on the company's own API key; Pat holds a personal AI key
// in the company. Everything is driven and read back through the server's HTTP routes:
// - Pat's comment, posted while Sam's run is live, is steered into that turn and accepted; Pat's next comment continues
//   the same conversation (the same native session, the provider's thread resumed, no "New session" line);
// - on a task where Pat never steered in, Pat's comment starts a new conversation, with the line.
// The provider holds the steered turn open until the runner delivers the steer that carries Pat's comment: an event, not
// a timer. Saving an API-key connection and agent setup ask the provider whether the key is valid; for the made-up keys
// only, helpers/upstream-openai-key-check.mjs answers that one check, so nothing leaves the machine.

const repoRoot = path.resolve(import.meta.dirname, "../../..");
const STEER_MARKER = "ready (steered in)";
const terminal = ["succeeded", "failed", "cancelled", "timed_out"];

let server: ChildProcess | null = null;
/** Settles when the server process exits, recorded at spawn so an exit before teardown is not missed. */
let serverExited: Promise<void> = Promise.resolve();
let serverHasExited = false;
let work = "";
let base = "";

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
      const [pair] = cookie.split(";");
      const index = pair!.indexOf("=");
      this.cookies.set(pair!.slice(0, index), pair!.slice(index + 1));
    }
    const text = await res.text();
    if (!res.ok) throw new Error(`${this.name} ${method} ${url} -> ${res.status} ${text.slice(0, 300)}`);
    return (text ? JSON.parse(text) : null) as T;
  }
}

/** The provider command: the fixture, with its ids renamed as the managed AI home needs, and the gated turn held. */
function writeProviderCommand(dir: string): string {
  const source = `#!${process.execPath}
const { spawn } = require("node:child_process");
const { appendFileSync, existsSync, rmSync } = require("node:fs");
const { createInterface } = require("node:readline");
const dir = ${JSON.stringify(dir)};
const log = (line) => appendFileSync(dir + "/provider.log", process.pid + " " + line + "\\n");
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ["--state-file", dir + "/state.json", "--durable-turn-ids", ...process.argv.slice(2)],
  { stdio: ["pipe", "pipe", "inherit"] });
const out = (line) => line.split("provider-").join("prv1-");
const back = (line) => line.split("prv1-").join("provider-");
let gated = false, held = null, steerId = null;
createInterface({ input: child.stdout }).on("line", (line) => {
  let frame = null; try { frame = JSON.parse(line); } catch {}
  if (frame && gated) {
    if (held === null && frame.method === "turn/completed") held = [];
    if (steerId !== null && frame.id === steerId) {
      process.stdout.write(out(line) + "\\n");
      log("released after steer");
      for (const h of held ?? []) process.stdout.write(out(h) + "\\n");
      gated = false; held = null; steerId = null;
      return;
    }
    if (held !== null) { held.push(line); return; }
  }
  process.stdout.write(out(line) + "\\n");
});
createInterface({ input: process.stdin }).on("line", (line) => {
  let frame = null; try { frame = JSON.parse(line); } catch {}
  if (frame && frame.method) log("request " + frame.method);
  if (frame && frame.method === "turn/start" && existsSync(dir + "/GATE")) { rmSync(dir + "/GATE"); gated = true; log("holding this turn"); }
  if (frame && frame.method === "turn/steer" && gated && line.includes(${JSON.stringify(STEER_MARKER)})) steerId = frame.id;
  child.stdin.write(back(line) + "\\n");
});
process.stdin.on("end", () => child.stdin.end());
child.on("exit", (code) => process.exit(code ?? 0));
`;
  const command = path.join(dir, "codex");
  writeFileSync(command, source);
  chmodSync(command, 0o755);
  return command;
}

describe("a person whose own accepted comment joined a conversation continues it, on the real server (fork)", () => {
  const sam = new Person("sam"), pat = new Person("pat");
  let providerDir = "";
  let companyId = "", agentId = "", patId = "";
  const providerLog = () => existsSync(path.join(providerDir, "provider.log")) ? readFileSync(path.join(providerDir, "provider.log"), "utf8") : "";

  beforeAll(async () => {
    if (!existsSync(defaultCapabilityRunnerdBinary()) || !existsSync(fakeCodexAppServer)) return;
    work = mkdtempSync(path.join(os.tmpdir(), "paperclip-steered-server-"));
    providerDir = path.join(work, "provider");
    const home = path.join(work, "home"), instanceId = "steered-server", codexHome = path.join(work, "codex-home");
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
      PAPERCLIP_RUNNER_BINARY: defaultCapabilityRunnerdBinary(),
      NODE_OPTIONS: `${process.env.NODE_OPTIONS ?? ""} --import=${path.join(repoRoot, "tests/e2e/fixtures/composer-stop-codex-loader.mjs")} --import=${path.join(import.meta.dirname, "helpers/upstream-openai-key-check.mjs")}` };
    const logFile = openSync(path.join(work, "server.log"), "a");
    server = spawn(process.execPath, ["cli/node_modules/tsx/dist/cli.mjs", "tests/e2e/start-e2e-server.ts"],
      { cwd: repoRoot, detached: true, stdio: ["ignore", logFile, logFile], env });
    const started = server;
    serverExited = new Promise(resolve => started.once("exit", () => { serverHasExited = true; resolve(); }));
    await until("the server's health route", async () => (await fetch(`${base}/api/health`)).ok, 300_000);

    await sam.req("POST", "/api/auth/sign-up/email", { name: "Sam Example", email: "sam@example.test", password: "sam-made-up-password" });
    await pat.req("POST", "/api/auth/sign-up/email", { name: "Pat Example", email: "pat@example.test", password: "pat-made-up-password" });
    const samId = (await sam.req("GET", "/api/auth/get-session")).user.id as string;
    patId = (await pat.req("GET", "/api/auth/get-session")).user.id as string;
    const bootstrap = execFileSync("pnpm", ["--filter", "@paperclipai/db", "exec", "tsx", "scripts/create-auth-bootstrap-invite.ts", "--config", config,
      "--base-url", base], { cwd: repoRoot, encoding: "utf8" });
    const bootstrapUrl = bootstrap.split(/\s+/).find(part => part.startsWith("http"))!;
    await sam.req("POST", `/api/invites/${new URL(bootstrapUrl).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
    companyId = (await sam.req("POST", "/api/companies", { name: "Made-up company" })).id;
    const invite = await sam.req("POST", `/api/companies/${companyId}/invites`, { allowedJoinTypes: "human", humanRole: "operator" });
    await pat.req("POST", `/api/invites/${new URL(invite.inviteUrl, base).pathname.split("/").at(-1)}/accept`, { requestType: "human" });

    // The company's own API key, and Pat's own personal key: Pat holds a personal credential in the company.
    const shared = await sam.req<{ connectionId: string; grantId: string }>("POST", `/api/companies/${companyId}/ai-connections`, {
      provider: "openai", method: "api_key", ownership: "shared", name: "Company key", apiKey: "made-up-openai-key-company", agentIds: [], allAgents: true });
    await pat.req("POST", `/api/companies/${companyId}/ai-connections`, { provider: "openai", method: "api_key", ownership: "personal",
      name: "Pat's own key", apiKey: "made-up-openai-key-pat", agentIds: [], allAgents: false });

    agentId = (await sam.req("POST", `/api/companies/${companyId}/agents`, { name: "Relay", role: "engineer", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model", lifecycleMode: "per_turn" },
      runtimeConfig: { aiConnection: { provider: "openai", method: "api_key", mode: "shared", connectionId: shared.connectionId, grantId: shared.grantId } } })).id;
    // Agent setup runs its own provider turn first.
    await until("agent setup", async () => { const agent = await sam.req("GET", `/api/agents/${agentId}`);
      return agent.status !== "paused" && agent.status !== "pending_approval"; });
  }, 600_000);

  afterAll(async () => {
    const signal = (name: NodeJS.Signals) => { try { process.kill(-server!.pid!, name); } catch { /* the group is gone */ } };
    /** Whether the server exited within `ms`: the recorded exit, or the bound. */
    const exitedWithin = (ms: number) => new Promise<boolean>(resolve => {
      const bound = setTimeout(() => resolve(serverHasExited), ms);
      void serverExited.then(() => { clearTimeout(bound); resolve(true); });
    });
    try {
      if (server?.pid && !serverHasExited) {
        signal("SIGTERM");
        if (!await exitedWithin(60_000)) {
          signal("SIGKILL");
          await exitedWithin(30_000);
        }
      }
    } finally {
      // The runner leaves some of its directories read-only; make them writable so the whole folder can go.
      if (work) {
        try { execFileSync("chmod", ["-R", "u+rwX", work]); } finally { rmSync(work, { recursive: true, force: true }); }
      }
    }
  }, 120_000);

  const runsOf = async (taskId: string) => (await sam.req<Array<{ runId: string; status: string }>>("GET", `/api/issues/${taskId}/runs`));
  const run = (id: string) => sam.req("GET", `/api/heartbeat-runs/${id}`);
  /** Sam's task, assigned to the agent; its first run is launched for Sam. */
  const samsTask = async (title: string) => (await sam.req("POST", `/api/companies/${companyId}/issues`, { title,
    description: "Sign in to the made-up service.", assigneeAgentId: agentId, status: "todo" })).id as string;
  const finished = (taskId: string, runId: string) => until(`run ${runId} to finish`, async () => {
    const row = (await runsOf(taskId)).find(r => r.runId === runId);
    return row && terminal.includes(row.status) && !(await runsOf(taskId)).some(r => ["queued", "running"].includes(r.status)) ? run(runId) : null;
  });
  /** Pat's next comment after the last run ended: the run it starts, finished, and what the task shows. */
  async function patsNextTurn(taskId: string) {
    const before = new Set((await runsOf(taskId)).map(r => r.runId));
    const logBefore = providerLog().length;
    await pat.req("POST", `/api/issues/${taskId}/comments`, { body: "Here is the address." });
    const next = await until("Pat's run", async () => (await runsOf(taskId)).find(r => !before.has(r.runId)));
    const done = await finished(taskId, next.runId);
    const comments = await sam.req<Array<{ presentation?: { kind?: string } | null; body: string }>>("GET", `/api/issues/${taskId}/comments`);
    const providerCalls = providerLog().slice(logBefore).split("\n").filter(line => /request thread\/(start|resume)/.test(line))
      .map(line => line.replace(/^\d+ request /, ""));
    return { done, newSessionLines: comments.filter(c => c.presentation?.kind === "system_notice").map(c => c.body), providerCalls };
  }

  realProcessIt("Pat's comment is steered into Sam's live turn and accepted; Pat's next comment continues the same conversation", async () => {
    writeFileSync(path.join(providerDir, "GATE"), "");
    const taskId = await samsTask("Made-up sign-in");
    const first = await until("Sam's run to be live", async () => (await runsOf(taskId)).find(r => r.status === "running"));
    await until("the provider to hold the turn", async () => providerLog().includes("holding this turn"));
    await pat.req("POST", `/api/issues/${taskId}/comments`, { body: STEER_MARKER });
    await until("the steer to be accepted", async () => (await run(first.runId)).responsibleUserId === patId);
    const firstDone = await finished(taskId, first.runId);
    const next = await patsNextTurn(taskId);
    const session = next.done.resultJson?.configFreshness?.session ?? {};
    const observed = { firstRun: firstDone.status, steerReleased: providerLog().includes("released after steer"), patsRun: next.done.status,
      sameNativeSession: next.done.nativeSessionId === firstDone.nativeSessionId,
      sessionIdBeforeIsPrevious: Boolean(firstDone.sessionIdAfter) && next.done.sessionIdBefore === firstDone.sessionIdAfter,
      reset: session.reset, taskSessionReused: session.taskSessionReused, credentialReset: session.credentialIdentityResetRunId === next.done.id,
      providerCalls: next.providerCalls, newSessionLines: next.newSessionLines.length };
    console.log("OBS steered", JSON.stringify(observed));
    expect(observed).toEqual({ firstRun: "succeeded", steerReleased: true, patsRun: "succeeded", sameNativeSession: true,
      sessionIdBeforeIsPrevious: true, reset: false, taskSessionReused: true, credentialReset: false, providerCalls: ["thread/resume"],
      newSessionLines: 0 });
  }, 600_000);

  realProcessIt("control: on a task where Pat never steered in, Pat's comment starts a new conversation with a \"New session\" line", async () => {
    const taskId = await samsTask("Made-up follow-up");
    const first = await until("Sam's run", async () => (await runsOf(taskId))[0]);
    const firstDone = await finished(taskId, first.runId);
    const next = await patsNextTurn(taskId);
    const session = next.done.resultJson?.configFreshness?.session ?? {};
    const observed = { firstRun: firstDone.status, firstRunForPat: firstDone.responsibleUserId === patId, patsRun: next.done.status,
      sameNativeSession: next.done.nativeSessionId === firstDone.nativeSessionId, reset: session.reset,
      credentialReset: session.credentialIdentityResetRunId === next.done.id, providerCalls: next.providerCalls,
      newSessionLines: next.newSessionLines.length };
    console.log("OBS never-steered", JSON.stringify(observed));
    expect(observed).toEqual({ firstRun: "succeeded", firstRunForPat: false, patsRun: "succeeded", sameNativeSession: false, reset: true,
      credentialReset: true, providerCalls: ["thread/start"], newSessionLines: 1 });
  }, 600_000);
});
