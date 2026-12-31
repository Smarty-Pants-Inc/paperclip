import { spawn, type ChildProcess } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer as createNetServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createDb, environments, instanceUserRoles } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// The real server, started as its own process, with a sandbox provider plugin installed through the server's own route.
// The plugin runs in its own worker process and returns the config it received, so a saved value is the value it saw.
const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
const support = await getEmbeddedPostgresTestSupport();

const provider = (driverKey: string, reuseLease: Record<string, unknown>) => ({
  driverKey, kind: "sandbox_provider", displayName: driverKey,
  configSchema: { type: "object", properties: { reuseLease: { type: "boolean", ...reuseLease } } },
});
const replacements = [
  { driverKey: "replacement-on", disabled: false, running: true },
  { driverKey: "replacement-off", disabled: true, running: false },
];
const manifest = {
  apiVersion: 1, version: "1.0.0", displayName: "Reuse lease defaults",
  description: "Sandbox providers with different reuseLease defaults.", author: "Test", categories: ["automation"],
  capabilities: ["environment.drivers.register"], entrypoints: { worker: "./worker.js" },
};
const worker = `import { createInterface } from "node:readline";
createInterface({ input: process.stdin }).on("line", line => {
  const { id, method, params } = JSON.parse(line);
  if (id === undefined || method === undefined) return;
  const result = method === "initialize" ? { ok: true, supportedMethods: ["environmentValidateConfig"] }
    : method === "environmentValidateConfig" ? { ok: true, normalizedConfig: { ...params.config } }
    : method === "health" ? { status: "ok" } : null;
  process.stdout.write(JSON.stringify({ jsonrpc: "2.0", id, result }) + "\\n");
  if (method === "shutdown") process.exit(0);
});
`;

describe.skipIf(!support.supported)("the provider's reuseLease default for an environment made through the API", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  let child: ChildProcess | undefined;
  let exited = false;
  let origin = "";
  let cookie = "";
  let companyId = "";
  const output: string[] = [];

  async function installPlugin(name: string, environmentDrivers: ReturnType<typeof provider>[]) {
    const pluginRoot = join(home, name);
    await mkdir(pluginRoot);
    await writeFile(join(pluginRoot, "package.json"), JSON.stringify({ name, version: "1.0.0",
      type: "module", paperclipPlugin: { manifest: "./manifest.js", worker: "./worker.js" } }));
    const declaration = { ...manifest, id: `test.${name}`, environmentDrivers };
    await writeFile(join(pluginRoot, "manifest.js"), `export default ${JSON.stringify(declaration)};\n`);
    await writeFile(join(pluginRoot, "worker.js"), worker);
    return api("POST", "/plugins/install", { packageName: pluginRoot, isLocalPath: true });
  }

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("reuse-lease-default-");
    db = createDb(database.connectionString);
    home = await mkdtemp(join(tmpdir(), "reuse-lease-default-"));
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
    child = spawn(process.execPath, ["--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), join(serverRoot, "src/index.ts")], {
      cwd: serverRoot, stdio: ["ignore", "pipe", "pipe"],
      env: {
        PATH: process.env.PATH, TMPDIR: process.env.TMPDIR, HOME: home, NODE_ENV: "test",
        PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: configPath, PAPERCLIP_INSTANCE_ID: "reuse-lease-default",
        DATABASE_URL: database.connectionString, PAPERCLIP_PUBLIC_URL: origin, PAPERCLIP_AUTH_RATE_LIMIT_ENABLED: "false",
        PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_DECISION_SIGNING_SECRET: `${randomUUID()}${randomUUID()}`,
        PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(), BETTER_AUTH_SECRET: randomUUID(),
        PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
        PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "info",
      },
    });
    child.once("exit", () => { exited = true; });
    await new Promise<void>((resolve, reject) => {
      const fail = (why: string) => reject(new Error(`${why}:\n${output.slice(-40).join("\n")}`));
      const timer = setTimeout(() => fail("Server not ready by the deadline"), 180_000);
      child!.once("exit", () => { clearTimeout(timer); fail("Server exited before it was ready"); });
      for (const stream of [child!.stdout!, child!.stderr!]) {
        createInterface({ input: stream }).on("line", text => {
          output.push(text.slice(0, 300));
          if (output.length > 200) output.shift();
          if (text.includes("Server startup recovery complete")) { clearTimeout(timer); resolve(); }
        });
      }
    });
    const signUp = await fetch(`${origin}/api/auth/sign-up/email`, { method: "POST", redirect: "manual",
      headers: { "content-type": "application/json", origin },
      body: JSON.stringify({ name: "Owner", email: `owner-${randomUUID().slice(0, 6)}@example.test`, password: randomUUID() }) });
    expect(signUp.status).toBe(200);
    cookie = signUp.headers.getSetCookie().map(value => value.split(";")[0]).join("; ");
    const { user } = await signUp.json() as { user: { id: string } };
    await db.insert(instanceUserRoles).values({ userId: user.id, role: "instance_admin" });
    companyId = (await api("POST", "/companies", { name: "Made-up company" })).id;
    const old = await installPlugin("old-reuse-lease-defaults", [
      ...replacements.map(({ driverKey, disabled }) => provider(driverKey, { default: disabled })),
      provider("disabled-only", { default: true }),
    ]);
    expect((await api("POST", `/plugins/${old.id}/disable`)).status).toBe("disabled");
    await installPlugin("reuse-lease-defaults", [
      provider("default-on", { default: true }),
      provider("default-off", { default: false }),
      provider("no-default", {}),
      provider("non-boolean-default", { default: "true" }),
      ...replacements.map(({ driverKey, running }) => provider(driverKey, { default: running })),
    ]);
  }, 300_000);

  afterAll(async () => {
    if (child && !exited) {
      child.kill("SIGTERM");
      await new Promise<void>(resolve => child!.once("exit", () => resolve()));
    }
    await database?.cleanup();
    if (home) await rm(home, { recursive: true, force: true });
  }, 120_000);

  async function api(method: string, path: string, body?: unknown): Promise<any> {
    const response = await fetch(`${origin}/api${path}`, { method, headers: { cookie, origin, "content-type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body) });
    const reply = await response.json().catch(() => null);
    if (!response.ok) throw new Error(`${method} ${path} answered ${response.status}: ${JSON.stringify(reply)}\n${output.slice(-20).join("\n")}`);
    return reply;
  }
  const create = async (driver: string, config: Record<string, unknown>): Promise<string> =>
    (await api("POST", `/companies/${companyId}/environments`, { name: `Environment ${randomUUID()}`, driver, config })).id;
  const saved = async (id: string) => (await api("GET", `/environments/${id}`)).config.reuseLease;

  it.each([
    ["default-on", {}, true],
    ["default-on", { reuseLease: false }, false],
    ["default-on", { reuseLease: true }, true],
    ["default-off", {}, false],
    ["no-default", {}, false],
    ["non-boolean-default", {}, false],
  ])("a new environment on %s with %j is saved with reuseLease %s", async (name, config, expected) => {
    expect(await saved(await create("sandbox", { provider: name, ...config }))).toBe(expected);
  });

  it.each(replacements)(
    "uses the running plugin's default ($running), not the disabled plugin's ($disabled), for $driverKey",
    async ({ driverKey, running }) => {
      expect(await saved(await create("sandbox", { provider: driverKey }))).toBe(running);
    },
  );

  it("rejects a provider served only by a disabled plugin", async () => {
    await expect(create("sandbox", { provider: "disabled-only" })).rejects.toThrow(
      /answered 422: .*plugin worker is not running/,
    );
  });

  it("an environment that changes to a sandbox takes the provider's default", async () => {
    const id = await create("ssh", { host: "sandbox.example.test", username: "someone", remoteWorkspacePath: "/work" });
    await api("PATCH", `/environments/${id}`, { driver: "sandbox", config: { provider: "default-on" } });
    expect(await saved(id)).toBe(true);
  });

  it("an edit of something else leaves a saved environment off, also one saved without the value", async () => {
    const chosen = await create("sandbox", { provider: "default-on", reuseLease: false });
    const older = await create("sandbox", { provider: "default-on", reuseLease: false });
    // The state of a row from before the server saved this value.
    await db.update(environments).set({ config: { provider: "default-on" } }).where(eq(environments.id, older));
    for (const id of [chosen, older]) {
      await api("PATCH", `/environments/${id}`, { config: { timeoutMs: 60_000 } });
      expect(await saved(id)).toBe(false);
    }
  });
});
