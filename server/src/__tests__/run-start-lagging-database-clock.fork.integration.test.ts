import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer as createNetServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createDb } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createMaintenanceS3Boundary } from "./helpers/maintenance/s3-boundary.js";

// The real server, started as its own process, on a real database whose clock is 90 seconds behind the server's.
// The claim of a run writes the end of its 60 second lease with the database's clock. Two places read it before the
// agent's program starts: the lease's own watch, and the writer check of a run log in object storage.
const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a server whose database clock is 90 seconds behind", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  const objectStorage = createMaintenanceS3Boundary();
  let child: ChildProcess | undefined;
  let exited = false;
  let origin = "";

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("lagging-clock-server-");
    // Every later session of this database, so every one of the server's, reads the time from the lagging functions.
    const setup = createDb(database.connectionString, { maxConnections: 1 });
    await setup.execute(sql.raw(`create function public.clock_timestamp() returns timestamptz language sql volatile
      as $$ select pg_catalog.clock_timestamp() - interval '90 seconds' $$`));
    await setup.execute(sql.raw(`create function public.now() returns timestamptz language sql stable
      as $$ select pg_catalog.now() - interval '90 seconds' $$`));
    await setup.execute(sql.raw(`alter database "${new URL(database.connectionString).pathname.slice(1)}" set search_path = public, pg_catalog`));
    await setup.$client.end();
    db = createDb(database.connectionString, { maxConnections: 1 });

    home = await mkdtemp(join(tmpdir(), "lagging-clock-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("base64"), { mode: 0o600 });
    await new Promise<void>(resolve => objectStorage.server.listen(0, "127.0.0.1", resolve));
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
      server: { deploymentMode: "local_trusted", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
      auth: { baseUrlMode: "auto", disableSignUp: false },
      storage: { provider: "local_disk", localDisk: { baseDir: join(home, "storage") } },
      secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: join(home, "master.key") } },
      telemetry: { enabled: false }, updates: { checkEnabled: false },
    }), { mode: 0o600 });
    child = spawn(process.execPath, ["--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), join(serverRoot, "src/index.ts")], {
      cwd: serverRoot, stdio: ["ignore", "pipe", "pipe"],
      env: {
        PATH: process.env.PATH, TMPDIR: process.env.TMPDIR, HOME: home, NODE_ENV: "test",
        PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: configPath, PAPERCLIP_INSTANCE_ID: "lagging-clock",
        DATABASE_URL: database.connectionString, PAPERCLIP_API_URL: origin,
        PAPERCLIP_STORAGE_PROVIDER: "s3", PAPERCLIP_STORAGE_S3_BUCKET: "maintenance-test", PAPERCLIP_STORAGE_S3_REGION: "us-east-1",
        PAPERCLIP_STORAGE_S3_ENDPOINT: `http://127.0.0.1:${(objectStorage.server.address() as AddressInfo).port}`,
        PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true", AWS_ACCESS_KEY_ID: "made-up", AWS_SECRET_ACCESS_KEY: "made-up",
        PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_DECISION_SIGNING_SECRET: `${randomUUID()}${randomUUID()}`,
        PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(),
        PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
        PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "info",
      },
    });
    child.once("exit", () => { exited = true; });
    const output: string[] = [];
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
  }, 240_000);

  afterAll(async () => {
    if (child && !exited) {
      child.kill("SIGTERM");
      await new Promise<void>(resolve => child!.once("exit", () => resolve()));
    }
    await new Promise<void>(resolve => { objectStorage.server.close(() => resolve()); objectStorage.server.closeAllConnections(); });
    await db?.$client.end({ timeout: 1 });
    await database?.cleanup();
    if (home) {
      // The server can leave read-only files in its home.
      execFileSync("chmod", ["-R", "u+rwX", home]);
      await rm(home, { recursive: true, force: true });
    }
  }, 120_000);

  async function api(method: string, path: string, body?: unknown): Promise<any> {
    const response = await fetch(`${origin}/api${path}`, { method, headers: { origin, "content-type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body) });
    const reply = await response.json().catch(() => null);
    expect(response.ok, `${method} ${path}: ${response.status} ${JSON.stringify(reply)}`).toBe(true);
    return reply;
  }

  it("starts an agent's run, opens its log in object storage and lets it finish", async () => {
    const [clock] = await db.execute<{ behind: number }>(sql`select extract(epoch from (${new Date().toISOString()}::timestamptz - clock_timestamp()))::float8 as behind`);
    expect(clock!.behind).toBeGreaterThan(80);

    const company = await api("POST", "/companies", { name: "Made-up company" });
    const agent = await api("POST", `/companies/${company.id}/agents`, { name: "Worker", role: "engineer", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "console.log('the work is done')"] } });
    await api("POST", `/companies/${company.id}/issues`, { title: "A task", status: "todo", assigneeAgentId: agent.id });

    const firstRun = async () => {
      const runs = await api("GET", `/companies/${company.id}/heartbeat-runs?agentId=${agent.id}`) as { createdAt: string; status: string; errorCode: string | null; logStore: string | null }[];
      const first = runs.sort((a, b) => a.createdAt.localeCompare(b.createdAt))[0];
      return first && { status: first.status, errorCode: first.errorCode, logStore: first.logStore };
    };
    await expect.poll(async () => (await firstRun())?.status, { timeout: 90_000, interval: 250 }).toMatch(/^(succeeded|failed|cancelled|timed_out)$/);
    expect(await firstRun()).toEqual({ status: "succeeded", errorCode: null, logStore: "s3_segments" });
  }, 120_000);
});
