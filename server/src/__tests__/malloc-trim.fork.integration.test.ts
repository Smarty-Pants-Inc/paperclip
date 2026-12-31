import { spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
const glibc = process.platform === "linux"
  && Boolean((process.report.getReport() as { header?: { glibcVersionRuntime?: string } }).header?.glibcVersionRuntime);

type Line = { msg: string; level: number; time: number; mallocTrim?: { ms: number; beforeMiB: number; afterMiB: number } };

async function startServer(connectionString: string, interval?: string) {
  const home = await mkdtemp(join(tmpdir(), "malloc-trim-"));
  await writeFile(join(home, "master.key"), randomBytes(32).toString("base64"), { mode: 0o600 });
  const reservation = createServer();
  await new Promise<void>((resolve, reject) => reservation.once("error", reject).listen(0, "127.0.0.1", resolve));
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
  // Production logging gives us one JSON object per line. Bound the whole child lifetime, not individual reads.
  const child = spawn(process.execPath, ["--import", "tsx", "src/index.ts"], {
    cwd: serverRoot, stdio: ["ignore", "pipe", "inherit"], timeout: 180_000, killSignal: "SIGKILL",
    env: {
      PATH: process.env.PATH, TMPDIR: process.env.TMPDIR, HOME: home, NODE_ENV: "production",
      PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: configPath, PAPERCLIP_INSTANCE_ID: "malloc-trim",
      DATABASE_URL: connectionString, PAPERCLIP_PUBLIC_URL: `http://127.0.0.1:${port}`,
      PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
      PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "info",
      PAPERCLIP_MALLOC_TRIM_INTERVAL_MS: interval,
    },
  });
  const closed = once(child, "close");
  const lines = createInterface({ input: child.stdout })[Symbol.asyncIterator]();
  const trims: Line[] = [];
  async function next(matches: (line: Line) => boolean): Promise<Line> {
    for (;;) {
      const { value, done } = await lines.next();
      if (done) throw new Error(`Server log ended unexpectedly (exit: ${await closed})`);
      let line: Line;
      try { line = JSON.parse(value); } catch { continue; }
      if (typeof line?.msg !== "string") continue;
      if (line.msg.startsWith("malloc trim")) trims.push(line);
      if (matches(line)) return line;
    }
  }
  return {
    trims,
    next,
    async ready() {
      const started = await next(line => line.msg.startsWith("Server startup recovery complete on "));
      // The server may select a different port if the requested one was taken.
      const address = started.msg.match(/127\.0\.0\.1:\d+$/)?.[0];
      expect(address).toBeDefined();
      const response = await fetch(`http://${address}/api/health`, { signal: AbortSignal.timeout(30_000) });
      expect(response.status).toBe(200);
      await response.body?.cancel();
    },
    async koffiLoaded() {
      const maps = await readFile(`/proc/${child.pid}/maps`, "utf8");
      return /koffi.*\.node$/m.test(maps);
    },
    async stop() {
      child.kill("SIGTERM");
      await closed;
      await rm(home, { recursive: true, force: true });
    },
  };
}

describe("a server that gives its freed memory back", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("malloc-trim-");
  }, 120_000);
  afterAll(async () => { await database?.cleanup(); }, 60_000);

  it("trims repeatedly with a one-second floor on glibc, or warns once without it", async () => {
    const server = await startServer(database.connectionString, "1");
    try {
      await server.ready();
      if (!glibc) {
        expect(server.trims).toMatchObject([{ level: 40, msg: expect.stringContaining("could not be loaded") }]);
        return;
      }
      expect(await server.koffiLoaded(), "native koffi mapped in the ready server").toBe(true);
      const trimmed = (line: Line) => line.msg === "malloc trim";
      const first = await server.next(trimmed);
      const second = await server.next(trimmed);
      // Allow for timer and log timestamp granularity. A busy host may delay either call.
      expect(second.time - first.time).toBeGreaterThanOrEqual(950);
      for (const line of server.trims) {
        expect(line).toMatchObject({ level: 30, msg: "malloc trim" });
        expect(Object.keys(line.mallocTrim!).sort()).toEqual(["afterMiB", "beforeMiB", "ms"]);
        for (const value of Object.values(line.mallocTrim!)) expect(Number.isInteger(value)).toBe(true);
        expect(line.mallocTrim!.ms).toBeGreaterThanOrEqual(0);
        expect(line.mallocTrim!.beforeMiB).toBeGreaterThan(0);
        expect(line.mallocTrim!.afterMiB).toBeGreaterThan(0);
      }
    } finally { await server.stop(); }
  }, 240_000);

  it.each([undefined, "", "0", "-1", "invalid", "Infinity"])("stays off for interval %j", async interval => {
    const server = await startServer(database.connectionString, interval);
    try {
      await server.ready();
      if (process.platform === "linux") expect(await server.koffiLoaded()).toBe(false);
      expect(server.trims).toHaveLength(0);
    } finally { await server.stop(); }
  }, 240_000);
});
