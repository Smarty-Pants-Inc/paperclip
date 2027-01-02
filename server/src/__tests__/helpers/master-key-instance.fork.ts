import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { createDb } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./embedded-postgres.js";

const START_DEADLINE_MS = 120_000;
const serverRoot = fileURLToPath(new URL("../../..", import.meta.url));

/** One instance: a database and a home folder that stay while its server is started and stopped. */
export async function masterKeyInstance() {
  const database = await startEmbeddedPostgresTestDatabase("paperclip-lost-master-key-");
  const db = createDb(database.connectionString);
  const home = await mkdtemp(join(tmpdir(), "paperclip-lost-master-key-"));
  const keyFile = join(home, "secrets", "master.key");
  const signingSecret = randomUUID();
  const stops = new Set<() => Promise<void>>();

  /** Starts the server. Settles when it is up, or with its exit code and output when it stops before that. */
  async function start(env: Record<string, string> = {}) {
    const reservation = createServer();
    await new Promise<void>((resolve) => reservation.listen(0, "127.0.0.1", resolve));
    const port = (reservation.address() as AddressInfo).port;
    await new Promise<void>((resolve) => reservation.close(() => resolve()));
    const config = join(home, "config.json");
    await writeFile(config, JSON.stringify({
      $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
      database: { mode: "postgres", connectionString: database.connectionString, backup: { enabled: false, intervalMinutes: 60, dir: join(home, "backups") } },
      logging: { mode: "file", logDir: join(home, "logs") },
      server: { deploymentMode: "local_trusted", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
      storage: { provider: "local_disk", localDisk: { baseDir: join(home, "storage") } },
      secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: keyFile } },
      telemetry: { enabled: false }, updates: { checkEnabled: false },
    }), { mode: 0o600 });
    const child = spawn(process.execPath, ["--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), join(serverRoot, "src/index.ts")], {
      cwd: serverRoot, stdio: ["ignore", "pipe", "pipe"],
      env: {
        PATH: process.env.PATH, TMPDIR: process.env.TMPDIR, HOME: home, NODE_ENV: "production",
        PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: config, PAPERCLIP_INSTANCE_ID: "lost-master-key",
        PAPERCLIP_RUNNER_STATE_DIR: join(home, "durable-sessions"), CODEX_HOME: join(home, "codex"), DATABASE_URL: database.connectionString,
        PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_DECISION_SIGNING_SECRET: `${randomUUID()}${randomUUID()}`,
        PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: signingSecret, BETTER_AUTH_SECRET: randomUUID(),
        PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
        PAPERCLIP_MIGRATION_PROMPT: "never", ...env,
      },
    });
    let output = "";
    const exited = new Promise<number | null>((resolve) => child.once("exit", (code) => resolve(code)));
    const stop = async () => { child.kill("SIGTERM"); await exited; stops.delete(stop); };
    stops.add(stop);
    let deadline: NodeJS.Timeout | undefined;
    const up = new Promise<"up">((resolve, reject) => {
      deadline = setTimeout(() => reject(new Error(`The server neither came up nor stopped:\n${output.slice(-3000)}`)), START_DEADLINE_MS);
      for (const stream of [child.stdout, child.stderr]) stream.on("data", (chunk) => {
        output += String(chunk);
        if (output.includes("Server startup recovery complete")) resolve("up");
      });
    });
    const first = await Promise.race([up, exited]).finally(() => clearTimeout(deadline));
    // The port asked for can be taken meanwhile. Then the server picks the next one and names it.
    const listening = /startup recovery complete on .*:(\d+)/.exec(output)?.[1] ?? port;
    const api = async (method: string, path: string, body?: unknown) => {
      const response = await fetch(`http://127.0.0.1:${listening}/api${path}`, { method,
        headers: body === undefined ? {} : { "content-type": "application/json" }, body: body === undefined ? undefined : JSON.stringify(body) });
      return { status: response.status, body: await response.json().catch(() => null) as any };
    };
    return { started: first === "up", exitCode: first === "up" ? null : first, output: () => output, api, stop };
  }

  return { db, home, keyFile, connectionString: database.connectionString, config: join(home, "config.json"), start, async dispose() {
    for (const stop of [...stops]) await stop();
    await db.$client.end({ timeout: 5 });
    await database.cleanup();
    await rm(home, { recursive: true, force: true });
  } };
}
