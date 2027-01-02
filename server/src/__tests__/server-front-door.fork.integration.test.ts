import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { eq } from "drizzle-orm";
import { build } from "esbuild";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, createDb, heartbeatRuns, instanceUserRoles } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { freePort, signUp, startServerProcess, type ServerProcess } from "./helpers/private-work-switch.js";

// The real server as its own process, on a real database, with the page it serves in development.
// Changing one of these runs this file on a pull request (scripts/ci/near-suites.mjs reads the paths):
// "../../../packages/shared/src/validators/access.ts"
const support = await getEmbeddedPostgresTestSupport();
const MINUTE = 60_000;
const helpers = fileURLToPath(new URL("../../../packages/adapter-utils/src/server-utils.ts", import.meta.url));
// What somebody could paste into the wrong setting. It has the length of a commit, but it isn't one.
const NOT_A_COMMIT = `made-up-secret-${"x".repeat(25)}`;

describe.skipIf(!support.supported)("what the running server tells a person", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  let origin: string;
  let server: ServerProcess;
  let owner: Awaited<ReturnType<typeof signUp>>;
  let companyId: string;
  let agentId: string;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("server-front-door-");
    db = createDb(database.connectionString);
    home = await mkdtemp(join(tmpdir(), "server-front-door-"));
  });
  beforeAll(async () => {
    const port = await freePort();
    origin = `http://127.0.0.1:${port}`;
    server = await startServerProcess(database.connectionString, home, port, undefined, {
      PAPERCLIP_BUILD_COMMIT: NOT_A_COMMIT,
      PAPERCLIP_UI_DEV_MIDDLEWARE: "true",
      PAPERCLIP_VITE_CACHE_DIR: join(home, "vite"),
    });
    owner = await signUp(server, "owner");
    await db.insert(instanceUserRoles).values({ userId: owner.id, role: "instance_admin" });
    const company = await server.api(owner.cookie, "POST", "/companies", { name: "Made-up company" });
    expect(company.status, JSON.stringify(company.body)).toBe(201);
    companyId = company.body.id;
    agentId = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", adapterType: "process",
      adapterConfig: { command: "true" }, status: "idle" });
  }, 240_000);
  afterAll(async () => {
    await server?.stop();
    await db?.$client.end();
    await database?.cleanup();
    if (!home) return;
    // The server keeps a run's instructions in folders that nobody may write to.
    execFileSync("chmod", ["-R", "u+w", home]);
    await rm(home, { recursive: true, force: true });
  }, 120_000);

  it("keeps a value that is no commit out of the page and the health answers", async () => {
    const page = await fetch(origin, { headers: { accept: "text/html" } });
    const html = await page.text();
    expect(page.status).toBe(200);
    expect(html.includes('<div id="root">')).toBe(true);
    expect(html.includes(NOT_A_COMMIT)).toBe(false);
    for (const cookie of [null, owner.cookie]) {
      const health = await server.api(cookie, "GET", "/health");
      expect(health.status).toBe(200);
      expect(JSON.stringify(health.body)).not.toContain(NOT_A_COMMIT);
    }
  });

  it("lets a person in whose account has neither a name nor an address", async () => {
    const person = await signUp(server, "nameless");
    await db.update(authUsers).set({ name: "  ", email: " " }).where(eq(authUsers.id, person.id));
    const session = await server.api(person.cookie, "GET", "/auth/get-session");
    expect(session.status, JSON.stringify(session.body)).toBe(200);
    expect(session.body.user).toMatchObject({ id: person.id, name: null, email: null });
    const profile = await server.api(person.cookie, "GET", "/auth/profile");
    expect(profile.status, JSON.stringify(profile.body)).toBe(200);
    expect(profile.body).toMatchObject({ id: person.id, name: null, email: null });
  });

  it("counts a run's silence from its own start, not from an older process or message", async () => {
    const now = Date.now();
    const at = (minutes: number) => new Date(now - minutes * MINUTE);
    const resumed = randomUUID(), silent = randomUUID();
    await db.insert(heartbeatRuns).values([
      // It took over a process that had been up for five hours.
      { id: resumed, companyId, agentId, status: "running", createdAt: at(3), startedAt: at(2),
        processStartedAt: at(300), lastOutputAt: at(290) },
      { id: silent, companyId, agentId, status: "running", createdAt: at(301), startedAt: at(300),
        processStartedAt: at(300), lastOutputAt: at(290) },
    ]);
    const live = await server.api(owner.cookie, "GET", `/companies/${companyId}/live-runs`);
    expect(live.status, JSON.stringify(live.body)).toBe(200);
    const silence = (id: string) => (live.body as unknown as { id: string; outputSilence: { level: string; silenceAgeMs: number } }[])
      .find(run => run.id === id)!.outputSilence;
    expect(silence(resumed).level).toBe("ok");
    expect(silence(resumed).silenceAgeMs).toBeLessThan(10 * MINUTE);
    expect(silence(silent).level).toBe("critical");
  });

  it("stops the program of an adapter from outside, which brings its own copy of our helpers", async () => {
    const root = join(home, "outside-adapter"), pidFile = join(home, "outside.pid");
    await mkdir(root);
    await writeFile(join(root, "package.json"), JSON.stringify({ name: "outside-adapter", version: "1.0.0", type: "module", main: "./index.js" }));
    await writeFile(join(root, "source.ts"), `
      import { runChildProcess } from ${JSON.stringify(helpers)};
      export const createServerAdapter = () => ({
        type: "outside_adapter", models: [],
        testEnvironment: async () => ({ adapterType: "outside_adapter", status: "pass", checks: [], testedAt: new Date().toISOString() }),
        execute: async (ctx) => {
          const done = await runChildProcess(ctx.runId, process.execPath, ["-e", ${JSON.stringify(
            `require("fs").writeFileSync(${JSON.stringify(pidFile)}, String(process.pid)); setInterval(() => {}, 1000);`)}],
            { cwd: ${JSON.stringify(home)}, env: {}, timeoutSec: 0, graceSec: 1, onLog: ctx.onLog });
          return { exitCode: done.exitCode, signal: done.signal, timedOut: done.timedOut };
        },
      });`);
    await build({ entryPoints: [join(root, "source.ts")], outfile: join(root, "index.js"), bundle: true, platform: "node", format: "esm",
      logLevel: "error", banner: { js: 'import { createRequire } from "node:module"; const require = createRequire(import.meta.url);' } });
    const installed = await server.api(owner.cookie, "POST", "/adapters/install", { packageName: root, isLocalPath: true });
    expect(installed.status, JSON.stringify(installed.body)).toBe(201);
    const outsider = randomUUID();
    await db.insert(agents).values({ id: outsider, companyId, name: "Outsider", role: "engineer", adapterType: "outside_adapter", adapterConfig: {}, status: "idle" });
    const run = await server.api(owner.cookie, "POST", `/agents/${outsider}/heartbeat/invoke`, {});
    expect(run.status, JSON.stringify(run.body)).toBe(202);
    const pid = await vi.waitFor(async () => Number(await readFile(pidFile, "utf8")), { timeout: 60_000, interval: 100 });
    const alive = () => { try { process.kill(pid, 0); return true; } catch { return false; } };
    try {
      expect(alive()).toBe(true);
      const stopped = await server.api(owner.cookie, "POST", `/heartbeat-runs/${run.body.id}/cancel`, {});
      expect(stopped.status, JSON.stringify(stopped.body)).toBe(200);
      await vi.waitFor(() => expect(alive()).toBe(false), { timeout: 15_000, interval: 100 });
    } finally {
      if (alive()) process.kill(pid, "SIGKILL");
    }
  }, 120_000);
});
