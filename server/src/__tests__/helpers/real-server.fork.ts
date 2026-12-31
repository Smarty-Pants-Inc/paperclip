import { execFileSync, spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, openSync, readdirSync, readFileSync, readlinkSync, rmSync, writeFileSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { createDb } from "@paperclipai/db";
import { defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import { fakeCodexAppServer } from "./native-restart.js";

// Fork. The real server as its own process from this checkout (authenticated mode, its own disposable database), with the
// real runner daemon and the repository's deterministic Codex protocol fixture as the provider. Two made-up people sign in
// and drive it through its HTTP routes.

const repoRoot = path.resolve(import.meta.dirname, "../../../..");
export const terminal = ["succeeded", "failed", "cancelled", "timed_out"];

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

export async function until<T>(description: string, check: () => Promise<T | null | undefined | false>, timeoutMs = 180_000, pauseMs = 200): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = await check().catch(() => null);
    if (value) return value;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${description}`);
    await new Promise(resolve => setTimeout(resolve, pauseMs));
  }
}

/** The provider command: the fixture, logging each request, that can hold one turn open or make a turn's end wait. */
function writeProviderCommand(dir: string): string {
  const source = `#!${process.execPath}
const { spawn } = require("node:child_process");
const { appendFileSync, existsSync, rmSync, watch } = require("node:fs");
const { createInterface } = require("node:readline");
const dir = ${JSON.stringify(dir)};
const log = (line) => appendFileSync(dir + "/provider.log", process.pid + " " + line + "\\n");
// A provider started while the file HOLD exists keeps its turn open until the Runner interrupts it.
const hold = existsSync(dir + "/HOLD");
if (hold) { rmSync(dir + "/HOLD"); log("holds its turn"); }
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ["--state-file", dir + "/state.json", "--durable-turn-ids", ...(hold ? ["--hold-turn"] : []),
  ...process.argv.slice(2)],
  { stdio: ["pipe", "pipe", "inherit"] });
// While the file GATE exists, a turn's end (and what follows it) waits; the turn stays running until GATE is removed.
const waiting = [];
const relay = () => { while (waiting.length && !(waiting[0].includes('"turn/completed"') && existsSync(dir + "/GATE")))
  process.stdout.write(waiting.shift() + "\\n"); };
watch(dir, relay);
createInterface({ input: child.stdout }).on("line", (line) => {
  waiting.push(line);
  if (line.includes('"turn/completed"') && existsSync(dir + "/GATE")) log("waits to end its turn");
  relay();
});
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

/** The Runner that the server starts. One that is started while the file SLOW exists writes its number into `held`, and signs in only once that file is gone. */
function writeSlowRunner(dir: string): string {
  const command = path.join(dir, "paperclip-runnerd");
  writeFileSync(command, `#!/bin/sh
if [ -e "${dir}/SLOW" ]; then echo $$ >> "${dir}/held"; while [ -e "${dir}/held" ]; do sleep 0.2; done; fi
exec "${defaultCapabilityRunnerdBinary()}" "$@"
`);
  chmodSync(command, 0o755);
  return command;
}

/** A signed-in person's own cookies. Each call names a fixed label; a failure reports only that label and the HTTP
 * status, never the path (which can hold an invite token), a cookie or the answer's body. */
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
    if (!res.ok || text === null) throw new Error(`${name} ${label} -> ${res.status}`);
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
export async function startServer(options: { slowRunner?: boolean } = {}) {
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
    OPENAI_API_KEY: "made-up-fixture-key", PAPERCLIP_RUNNER_BINARY: options.slowRunner ? writeSlowRunner(providerDir) : defaultCapabilityRunnerdBinary(),
    NODE_OPTIONS: `${process.env.NODE_OPTIONS ?? ""} --import=${path.join(repoRoot, "tests/e2e/fixtures/composer-stop-codex-loader.mjs")}` };
  const serverLog = path.join(work, "server.log");
  const launch = (script: string, more: NodeJS.ProcessEnv = {}) => {
    const child = spawn(process.execPath, ["cli/node_modules/tsx/dist/cli.mjs", script],
      { cwd: repoRoot, detached: true, stdio: ["ignore", openSync(serverLog, "a"), openSync(serverLog, "a")], env: { ...env, ...more } });
    // Recorded from the spawn on, so teardown never waits for an exit that already happened (a server that failed to start).
    const exited = new Promise<void>(resolve => child.once("exit", () => resolve()));
    const exitedWithin = (ms: number) => new Promise<boolean>(resolve => {
      const timer = setTimeout(() => resolve(false), ms);
      void exited.then(() => { clearTimeout(timer); resolve(true); });
    });
    return { child, exitedWithin };
  };
  let { child, exitedWithin } = launch("tests/e2e/start-e2e-server.ts");
  /** The server is gone from one moment to the next, without a word to its database. Another one starts on that database once `between` is done. */
  async function restart(between: () => Promise<void>) {
    const connectionString = JSON.parse(readFileSync(config, "utf8")).database.connectionString as string;
    const wrapper = String(child.pid), parentOf = (pid: string) => { try { return readFileSync(`/proc/${pid}/stat`, "utf8").split(") ")[1]!.split(" ")[1]; } catch { return null; } };
    for (const pid of readdirSync("/proc").filter(entry => /^\d+$/.test(entry) && parentOf(entry) === wrapper)) process.kill(Number(pid), "SIGKILL");
    if (!(await exitedWithin(30_000))) throw new Error("the server is still there");
    await between();
    ({ child, exitedWithin } = launch("server/src/index.ts", { DATABASE_URL: connectionString }));
    await until("the next server's health route", async () => (await fetch(`${base}/api/health`)).ok, 300_000);
  }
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
    return { avery, blake, db, companyId, agents, providerDir, providerLog, restart, stop };
  } catch (error) {
    await stop();
    throw error;
  }
}

export type Server = Awaited<ReturnType<typeof startServer>>;
