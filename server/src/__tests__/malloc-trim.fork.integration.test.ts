import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { randomBytes } from "node:crypto";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// The real server, started as its own process, with the real addon compiled as the image compiles it. The test reads
// the server's log and, from the system, which files the server has loaded.
const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
const nodeHeaders = join(dirname(process.execPath), "../include/node");

type Line = { msg?: string; mallocTrim?: { ms: number; beforeMiB: number; afterMiB: number } };

const support = await getEmbeddedPostgresTestSupport();
const glibc = process.platform === "linux"
  && Boolean((process.report.getReport() as { header?: { glibcVersionRuntime?: string } }).header?.glibcVersionRuntime);

async function startServer(connectionString: string, extra: Record<string, string>) {
  const home = await mkdtemp(join(tmpdir(), "malloc-trim-"));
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
      PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: configPath, PAPERCLIP_INSTANCE_ID: "malloc-trim",
      DATABASE_URL: connectionString, PAPERCLIP_PUBLIC_URL: `http://127.0.0.1:${port}`,
      PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
      PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "info", ...extra,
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
    lines,
    /** The first log line at or after `from` that holds; fails at the one deadline or when the server exits. */
    async line(from: number, holds: (line: Line) => boolean) {
      let timer: NodeJS.Timeout | undefined;
      const failed = new Promise<never>((_, reject) => {
        const fail = (why: string) => () => reject(new Error(`${why}:\n${output.slice(-30).join("\n")}`));
        timer = setTimeout(fail("No such line by the deadline"), 180_000);
        void exited.then(fail("The server exited"));
      });
      failed.catch(() => {});
      try {
        for (let at = from; ; at++) {
          while (at >= lines.length) await Promise.race([failed, new Promise<void>(resolve => { arrived = resolve; })]);
          if (holds(lines[at]!)) return { line: lines[at]!, next: at + 1 };
        }
      } finally { clearTimeout(timer); }
    },
    loadedFiles: () => readFile(`/proc/${child.pid}/maps`, "utf8"),
    async stop() {
      if (child.exitCode === null && child.signalCode === null) child.kill("SIGTERM");
      await exited;
      await rm(home, { recursive: true, force: true });
    },
  };
}

const started = (line: Line) => Boolean(line.msg?.includes("Server startup recovery complete"));

describe.skipIf(!support.supported || !glibc)("a server that gives its freed memory back", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let folder: string;
  let addon: string;

  beforeAll(async () => {
    folder = await mkdtemp(join(tmpdir(), "malloc-trim-addon-"));
    addon = join(folder, "malloc-trim.node");
    execFileSync("cc", ["-O2", "-Wall", "-Wextra", "-Werror", "-shared", "-fPIC", `-I${nodeHeaders}`, join(serverRoot, "native/malloc-trim.c"), "-o", addon]);
    database = await startEmbeddedPostgresTestDatabase("malloc-trim-");
  }, 120_000);
  afterAll(async () => {
    await database?.cleanup();
    if (folder) await rm(folder, { recursive: true, force: true });
  }, 60_000);

  it("trims at the interval and logs the time and the memory of each call", async () => {
    const server = await startServer(database.connectionString, { PAPERCLIP_MALLOC_TRIM_INTERVAL_MS: "1000", PAPERCLIP_MALLOC_TRIM_ADDON: addon });
    try {
      const trimmed = (line: Line) => line.msg === "malloc trim";
      const first = await server.line(0, trimmed);
      const second = await server.line(first.next, trimmed);
      for (const { line } of [first, second]) {
        expect(Object.keys(line.mallocTrim!).sort()).toEqual(["afterMiB", "beforeMiB", "ms"]);
        for (const value of Object.values(line.mallocTrim!)) expect(Number.isInteger(value)).toBe(true);
        expect(line.mallocTrim!.ms).toBeGreaterThanOrEqual(0);
        expect(line.mallocTrim!.afterMiB).toBeGreaterThan(0);
      }
      expect(await server.loadedFiles()).toContain(addon);
      // It serves while it trims.
      expect((await fetch(`${server.origin}/api/health`)).status).toBe(200);
    } finally { await server.stop(); }
  }, 300_000);

  it("does nothing until the interval is set", async () => {
    const server = await startServer(database.connectionString, { PAPERCLIP_MALLOC_TRIM_ADDON: addon });
    try {
      await server.line(0, started);
      expect(await server.loadedFiles()).not.toContain(addon);
    } finally { await server.stop(); }
  }, 300_000);

  it("starts without the addon and says so", async () => {
    const server = await startServer(database.connectionString, { PAPERCLIP_MALLOC_TRIM_INTERVAL_MS: "1000" });
    try {
      await server.line(0, line => Boolean(line.msg?.startsWith("malloc trim is on, but its addon did not load")));
      await server.line(0, started);
      expect((await fetch(`${server.origin}/api/health`)).status).toBe(200);
    } finally { await server.stop(); }
  }, 300_000);
});
