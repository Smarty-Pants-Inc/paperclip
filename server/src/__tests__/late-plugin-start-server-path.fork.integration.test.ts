import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { chmod, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer as createNetServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { createDb, instanceUserRoles } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// The real server, started as its own process the way servers that share one database run, with the repository's fake
// sandbox add-on installed from a folder. The add-on's worker answers only once the file `go` exists, so a start
// without it misses the server's own deadline, as on a machine that is busy with something else.
const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
const fakeSandboxSource = fileURLToPath(new URL("../../../packages/plugins/paperclip-plugin-fake-sandbox/src/", import.meta.url));
const pluginSdk = fileURLToPath(new URL("../../../packages/plugins/sdk/dist/index.js", import.meta.url));
const support = await getEmbeddedPostgresTestSupport();
const PLUGIN_KEY = "paperclip.fake-sandbox-provider";
const NOT_RUNNING = "plugin_not_running";

type Reply = { status: number; body: any };

describe.skipIf(!support.supported)("an add-on that starts late on a server that shares its database", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let home: string;
  let go: string;
  let env: NodeJS.ProcessEnv;
  let origin = "";
  let cookie = "";
  let child: ChildProcess | undefined;
  let lines: string[] = [];
  const watchers = new Set<() => void>();
  let pluginId = "";
  let agentId = "";
  let companyId = "";

  /** Resolves when the server's log since its last start holds `count` lines with `text`. */
  function logged(text: string, count = 1, withinMs = 180_000): Promise<void> {
    return new Promise((resolve, reject) => {
      const check = () => {
        if (lines.filter(line => line.includes(text)).length < count) return;
        clearTimeout(timer);
        watchers.delete(check);
        resolve();
      };
      const timer = setTimeout(() => {
        watchers.delete(check);
        reject(new Error(`No ${count} x "${text}" within ${withinMs} ms:\n${lines.slice(-40).join("\n")}`));
      }, withinMs);
      watchers.add(check);
      check();
    });
  }

  async function startServer() {
    lines = [];
    const started = spawn(process.execPath, ["--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), join(serverRoot, "src/index.ts")],
      { cwd: serverRoot, stdio: ["ignore", "pipe", "pipe"], env });
    child = started;
    for (const stream of [started.stdout!, started.stderr!]) {
      createInterface({ input: stream }).on("line", line => {
        if (child !== started) return;
        lines.push(line.slice(0, 400));
        for (const check of [...watchers]) check();
      });
    }
    const ended = new Promise<never>((_resolve, reject) => started.once("exit", () => {
      if (child === started) reject(new Error(`The server ended:\n${lines.slice(-40).join("\n")}`));
    }));
    ended.catch(() => undefined);
    await Promise.race([logged("Server startup recovery complete"), ended]);
  }

  async function stopServer() {
    const stopping = child;
    child = undefined;
    if (!stopping || stopping.exitCode !== null || stopping.signalCode !== null) return;
    const gone = new Promise<void>(resolve => stopping.once("exit", () => resolve()));
    stopping.kill("SIGTERM");
    await gone;
  }

  async function api(method: string, path: string, body?: unknown): Promise<Reply> {
    const response = await fetch(`${origin}/api${path}`, { method, headers: { cookie, origin, "content-type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body) });
    return { status: response.status, body: await response.json().catch(() => null) };
  }
  const warningsOf = (health: any) => ((health.warnings ?? []) as { code: string; message: string }[]).filter(warning => warning.code === NOT_RUNNING);
  const signedIn = async () => (await api("GET", "/health")).body;
  const anonymous = async () => (await fetch(`${origin}/api/health`)).json();

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("late-plugin-start-");
    home = await mkdtemp(join(tmpdir(), "late-plugin-start-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("base64"), { mode: 0o600 });
    const reservation = createNetServer();
    await new Promise<void>(resolve => reservation.listen(0, "127.0.0.1", resolve));
    const port = (reservation.address() as AddressInfo).port;
    await new Promise<void>(resolve => reservation.close(() => resolve()));
    origin = `http://127.0.0.1:${port}`;
    const configPath = join(home, "config.json");
    await writeFile(configPath, JSON.stringify({
      $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
      database: { mode: "postgres", connectionString: database.connectionString, backup: { enabled: false, intervalMinutes: 60, dir: join(home, "backups") } },
      logging: { mode: "file", logDir: join(home, "logs") },
      server: { deploymentMode: "authenticated", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
      auth: { baseUrlMode: "auto", disableSignUp: false },
      storage: { provider: "local_disk", localDisk: { baseDir: join(home, "storage") } },
      secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: join(home, "master.key") } },
      telemetry: { enabled: false }, updates: { checkEnabled: false },
    }), { mode: 0o600 });
    env = {
      PATH: process.env.PATH, TMPDIR: process.env.TMPDIR, HOME: home, NODE_ENV: "test",
      PAPERCLIP_CROSS_PROCESS_WORK: "true",
      PAPERCLIP_CROSS_PROCESS_DIRECT_DATABASE_ENDPOINTS: new URL(database.connectionString).host,
      PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: configPath, PAPERCLIP_INSTANCE_ID: "late-plugin-start",
      DATABASE_URL: database.connectionString, PAPERCLIP_PUBLIC_URL: origin, PAPERCLIP_AUTH_RATE_LIMIT_ENABLED: "false",
      PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_DECISION_SIGNING_SECRET: `${randomUUID()}${randomUUID()}`,
      PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(), BETTER_AUTH_SECRET: randomUUID(),
      PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
      PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "info",
    };

    const addOn = join(home, "add-on");
    go = join(addOn, "go");
    await mkdir(addOn);
    await writeFile(go, "");
    await writeFile(join(addOn, "package.json"), JSON.stringify({ name: "late-fake-sandbox", version: "0.1.0", type: "module",
      paperclipPlugin: { manifest: "./manifest.ts", worker: "./worker.ts" } }));
    await writeFile(join(addOn, "manifest.ts"), `import manifest from ${JSON.stringify(join(fakeSandboxSource, "manifest.ts"))};
export default { ...manifest, entrypoints: { worker: "./worker.ts" } };
`);
    await writeFile(join(addOn, "worker.ts"), `import { existsSync, watch } from "node:fs";
import { runWorker } from ${JSON.stringify(pluginSdk)};
import plugin from ${JSON.stringify(join(fakeSandboxSource, "plugin.ts"))};
const go = ${JSON.stringify(go)};
await new Promise<void>(resolve => {
  const watcher = watch(${JSON.stringify(addOn)}, () => check());
  const check = () => { if (existsSync(go)) { watcher.close(); resolve(); } };
  check();
});
if (existsSync(go + ".fail")) throw new Error("Worker startup failed");
export default plugin;
runWorker(plugin, import.meta.url);
`);
    // Stands in for the Gemini program: it answers "hello", which is also what the check of a new agent asks for.
    const program = join(home, "gemini");
    await writeFile(program, `#!/usr/bin/env node
for (const line of [{ type: "system", subtype: "init", session_id: "late-start" },
  { type: "assistant", message: { content: [{ type: "text", text: "hello" }] } },
  { type: "result", subtype: "success", session_id: "late-start", result: "hello" }]) console.log(JSON.stringify(line));
`);
    await chmod(program, 0o755);

    await startServer();
    const signUp = await fetch(`${origin}/api/auth/sign-up/email`, { method: "POST", headers: { "content-type": "application/json", origin },
      body: JSON.stringify({ name: "Owner", email: "owner@example.test", password: randomUUID() }) });
    expect(signUp.status).toBe(200);
    cookie = signUp.headers.getSetCookie().map(value => value.split(";")[0]).join("; ");
    const db = createDb(database.connectionString);
    await db.insert(instanceUserRoles).values({ userId: ((await signUp.json()) as { user: { id: string } }).user.id, role: "instance_admin" });
    await db.$client.end();
    const company = await api("POST", "/companies", { name: "Made-up company" });
    expect(company.status).toBe(201);
    companyId = company.body.id;
    const installed = await api("POST", "/plugins/install", { packageName: addOn, isLocalPath: true });
    expect(installed, JSON.stringify(installed.body)).toMatchObject({ status: 200, body: { pluginKey: PLUGIN_KEY, status: "ready" } });
    pluginId = installed.body.id;
    const environment = await api("POST", `/companies/${companyId}/environments`, { name: "Fake sandbox", driver: "sandbox",
      config: { provider: "fake-plugin", image: "fake:latest", timeoutMs: 60_000, reuseLease: false } });
    expect(environment.status, JSON.stringify(environment.body)).toBe(201);
    const agent = await api("POST", `/companies/${companyId}/agents`, { name: "Worker", role: "engineer", adapterType: "gemini_local",
      adapterConfig: { engine: "cli", command: program, env: { GEMINI_API_KEY: "made-up" } }, defaultEnvironmentId: environment.body.id });
    expect(agent.status, JSON.stringify(agent.body)).toBe(201);
    agentId = agent.body.id;
    // A new agent is made ready after the reply.
    await vi.waitFor(async () => expect((await api("GET", `/agents/${agentId}`)).body.status).toBe("idle"), { timeout: 60_000, interval: 250 });
    expect(warningsOf(await signedIn())).toEqual([]);
    await stopServer();
  }, 400_000);

  afterAll(async () => {
    await stopServer();
    await database?.cleanup();
    if (!home) return;
    // The server keeps some of its folders read-only.
    execFileSync("chmod", ["-R", "u+w", home]);
    await rm(home, { recursive: true, force: true });
  }, 120_000);

  // A restart on which the add-on is late. It misses both of the server's own first starts: the one with the server, and
  // the one when it begins to listen to the other servers.
  beforeEach(async () => {
    await stopServer();
    await rm(go, { force: true });
    await rm(go + ".fail", { force: true });
    await startServer();
    await logged("failed to activate plugin", 2);
  }, 400_000);

  it("is named on the health page until it runs", async () => {
    const full = await signedIn();
    expect({ status: full.status, warnings: warningsOf(full) }).toEqual({ status: "ok",
      warnings: [{ code: NOT_RUNNING, message: expect.stringContaining(PLUGIN_KEY) }] });
    // Someone who is not signed in learns that an add-on is missing, not which one.
    expect(warningsOf(await anonymous())).toEqual([{ code: NOT_RUNNING, message: expect.not.stringContaining(PLUGIN_KEY) }]);
  }, 60_000);

  it("is started by the server itself, without a restart and without a run", async () => {
    await writeFile(go, "");
    await logged("plugin activated successfully", 1, 90_000);
    expect(warningsOf(await signedIn())).toEqual([]);
    expect(warningsOf(await anonymous())).toEqual([]);
  }, 120_000);

  it("keeps a run that needs it waiting, and no run fails", async () => {
    const wake = await api("POST", `/agents/${agentId}/wakeup`, { source: "on_demand", triggerDetail: "manual" });
    expect(wake.status, JSON.stringify(wake.body)).toBe(202);
    // The next starts come too late as well.
    await logged("failed to activate plugin", 4);
    await writeFile(go, "");
    await logged("plugin activated successfully");
    const runs = async () => ((await api("GET", `/companies/${companyId}/heartbeat-runs?agentId=${agentId}`)).body as
      { status: string; error: string | null }[]).map(({ status, error }) => ({ status, error }));
    await vi.waitFor(async () => expect(await runs()).toEqual([{ status: "succeeded", error: null }]), { timeout: 60_000, interval: 500 });
  }, 400_000);

  it("is left alone when it is switched off meanwhile", async () => {
    expect((await api("POST", `/plugins/${pluginId}/disable`, {})).status).toBe(200);
    expect(warningsOf(await signedIn())).toEqual([]);
    await writeFile(go, "");
    expect((await api("POST", `/plugins/${pluginId}/enable`, {})).status).toBe(200);
    await logged("plugin activated successfully");
    expect(warningsOf(await signedIn())).toEqual([]);
  }, 400_000);

  it("stops requeuing the run when a startup error breaks the timeout streak", async () => {
    // After the two missed deadlines, every new worker exits immediately instead of timing out.
    await writeFile(go + ".fail", "");
    await writeFile(go, "");
    const wake = await api("POST", `/agents/${agentId}/wakeup`, { source: "on_demand", triggerDetail: "manual" });
    expect(wake.status).toBe(202);
    expect(wake.body.id).toBeTruthy();
    await expect.poll(async () => {
      const { body } = await api("GET", `/heartbeat-runs/${wake.body.id}`);
      return { status: body.status, error: body.error };
    }, { timeout: 30_000, interval: 500 }).toEqual({
      status: "failed", error: expect.stringContaining("its worker is not running"),
    });
  }, 60_000);
});
