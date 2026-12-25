import { spawn, type ChildProcess } from "node:child_process";
import { randomBytes } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// The real server, started as its own process. The test reads the line it writes about its places for prepared
// statements, with the interval set to one second in place of ten minutes.
const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
const COUNTS = ["demoted", "pinned", "restartedTransactions", "retried", "texts", "unprepared"];
const DEADLINE_MS = 60_000;

type Counts = Record<string, number> | null;
type Line = { msg?: string; preparedStatements?: Record<string, Counts> };

const support = await getEmbeddedPostgresTestSupport();

async function startServer(connectionString: string, extra: Record<string, string>) {
  const home = await mkdtemp(join(tmpdir(), "prepared-report-"));
  await writeFile(join(home, "master.key"), randomBytes(32).toString("base64"), { mode: 0o600 });
  const reservation = createServer();
  await new Promise<void>(resolve => reservation.listen(0, "127.0.0.1", resolve));
  const port = (reservation.address() as AddressInfo).port;
  await new Promise<void>(resolve => reservation.close(() => resolve()));
  const configPath = join(home, "config.json");
  await writeFile(configPath, JSON.stringify({
    $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
    database: { mode: "postgres", connectionString, backup: { enabled: false, intervalMinutes: 60, dir: join(home, "backups") } },
    logging: { mode: "file", logDir: join(home, "logs") },
    server: { deploymentMode: "local_trusted", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
    auth: { baseUrlMode: "auto", disableSignUp: false },
    storage: { provider: "local_disk", localDisk: { baseDir: join(home, "storage") } },
    secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: join(home, "master.key") } },
    telemetry: { enabled: false }, updates: { checkEnabled: false },
  }), { mode: 0o600 });
  const output: string[] = [];
  const lines: Line[] = [];
  let arrived = () => {};
  // NODE_ENV=production writes each log line as one JSON object.
  const child: ChildProcess = spawn(process.execPath, ["--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), join(serverRoot, "src/index.ts")], {
    cwd: serverRoot, stdio: ["ignore", "pipe", "pipe"],
    env: {
      PATH: process.env.PATH, TMPDIR: process.env.TMPDIR, HOME: home, NODE_ENV: "production",
      PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: configPath, PAPERCLIP_INSTANCE_ID: "prepared-report",
      DATABASE_URL: connectionString, PAPERCLIP_PUBLIC_URL: `http://127.0.0.1:${port}`,
      PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
      PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "info",
      PAPERCLIP_PREPARED_STATEMENT_REPORT_INTERVAL_MS: "1000", ...extra,
    },
  });
  const exited = new Promise<void>(resolve => child.once("exit", () => resolve()));
  for (const stream of [child.stdout!, child.stderr!]) {
    createInterface({ input: stream }).on("line", text => {
      output.push(text.slice(0, 300));
      if (output.length > 60) output.shift();
      try { lines.push(JSON.parse(text) as Line); } catch { return; }
      arrived();
    });
  }
  return {
    origin: `http://127.0.0.1:${port}`,
    /** The first report at or after `from` that holds; fails at the one deadline or when the server exits. */
    async report(from: number, holds: (line: Line) => boolean, deadlineMs = DEADLINE_MS) {
      let timer: NodeJS.Timeout | undefined;
      const failed = new Promise<never>((_, reject) => {
        const fail = (why: string) => () => reject(new Error(`${why}:\n${output.slice(-30).join("\n")}`));
        timer = setTimeout(fail("No such report by the deadline"), deadlineMs);
        void exited.then(fail("The server exited"));
      });
      // Lines already read need no wait, and the server is stopped after them.
      failed.catch(() => {});
      try {
        for (let at = from; ; at++) {
          while (at >= lines.length) await Promise.race([failed, new Promise<void>(resolve => { arrived = resolve; })]);
          const line = lines[at]!;
          if (line.msg === "prepared statement counts" && holds(line)) return { line, next: at + 1 };
        }
      } finally { clearTimeout(timer); }
    },
    reportsSoFar: () => lines.length,
    async stop() {
      if (child.exitCode === null && child.signalCode === null) child.kill("SIGTERM");
      await exited;
      await rm(home, { recursive: true, force: true });
    },
  };
}

describe.skipIf(!support.supported)("the prepared statement counts a real server process writes", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let server: Awaited<ReturnType<typeof startServer>> | undefined;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("prepared-report-");
  }, 120_000);
  afterAll(async () => { await database?.cleanup(); }, 60_000);

  it("gives counts for each database client, and they follow what the server sends", async () => {
    server = await startServer(database.connectionString,
      { DATABASE_PREPARED_STATEMENTS: "true", DATABASE_MIGRATION_URL: database.connectionString });
    try {
      const first = await server.report(0, () => true, 180_000);
      expect(Object.keys(first.line.preparedStatements!).sort()).toEqual(["main", "migration"]);
      for (const counts of Object.values(first.line.preparedStatements!)) {
        // Numbers under these names and nothing else: no statement's text or value.
        expect(Object.keys(counts!).sort()).toEqual(COUNTS);
        for (const value of Object.values(counts!)) expect(Number.isInteger(value)).toBe(true);
      }
      const before = first.line.preparedStatements!.main!.texts!;
      expect(before).toBeGreaterThan(0);
      expect(before).toBeLessThanOrEqual(1_000);

      // Routes the server has not served yet send statements it has not prepared yet, so more places are taken.
      const made = await fetch(`${server.origin}/api/companies`, { method: "POST",
        headers: { "content-type": "application/json", origin: server.origin }, body: JSON.stringify({ name: "Made-up company" }) });
      expect(made.status).toBe(201);
      const { id } = await made.json() as { id: string };
      for (const path of ["agents", "issues", "projects", "goals", "activity", "dashboard"]) {
        expect((await fetch(`${server.origin}/api/companies/${id}/${path}`)).status, path).toBe(200);
      }
      await server.report(server.reportsSoFar(), line => line.preparedStatements!.main!.texts! > before);
    } finally { await server.stop(); }
  }, 300_000);

  it("gives one client where the server has one, and null where it prepares nothing", async () => {
    server = await startServer(database.connectionString, { DATABASE_PREPARED_STATEMENTS: "false" });
    try {
      const first = await server.report(0, () => true, 180_000);
      expect(first.line.preparedStatements).toEqual({ main: null });
      // The next one comes by the same interval.
      await server.report(first.next, () => true);
    } finally { await server.stop(); }
  }, 300_000);
});
