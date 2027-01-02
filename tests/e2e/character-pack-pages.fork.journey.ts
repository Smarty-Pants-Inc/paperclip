import { spawn, type ChildProcess } from "node:child_process";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { closeSync, openSync, readFileSync } from "node:fs";
import { mkdtemp, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test } from "@playwright/test";
import { startEmbeddedPostgresTestDatabase } from "../../packages/db/src/test-embedded-postgres.js";

// Ours. A build with a character pack: its stills, its live player and its control for an agent's look. The fork ships
// no pack, so this flow runs its own server and builds its own pages with a made-up one (character-pack-pages/).
// No file of the checkout and nothing in server/ui-dist is written.
test.setTimeout(600_000);

const HERE = path.resolve("tests/e2e/character-pack-pages");
const SET = "made-up-set";
const LIST = JSON.stringify({ versions: [SET], defaultVersion: null });
const DESKTOP = { width: 1280, height: 900 };
const PHONE = { width: 390, height: 844 };
const PACK_FILE = /\/assets\/character-pack-[^/]*\.js$/;
const look = (characterVersion: string) => ({ schemaVersion: 1, characterVersion, paletteId: "deep-tide" });

type Shown = { afterMs: number; control: boolean };

// Runs in the page. What stands below the control can load long after the control's spot is there, seconds on a slow
// machine, so the page itself notes how long after the spot appeared its neighbour was first in sight, and whether the
// control was in it by then.
function watchBelow() {
  let spot = 0;
  const seen = new MutationObserver(() => {
    const host = document.querySelector('main div.mb-6[class~="empty:hidden"]');
    const below = host?.nextElementSibling;
    if (!host || !below) return;
    spot ||= performance.now();
    if (getComputedStyle(below).visibility === "hidden") return;
    (window as { belowShown?: Shown }).belowShown = { afterMs: performance.now() - spot, control: host.childElementCount > 0 };
    seen.disconnect();
  });
  seen.observe(document, { subtree: true, childList: true, attributes: true });
}

async function freePort() {
  const socket = createServer().listen(0, "127.0.0.1");
  await once(socket, "listening");
  const address = socket.address();
  socket.close();
  await once(socket, "close");
  if (!address || typeof address === "string") throw new Error("Expected a loopback port");
  return address.port;
}

/** A child process whose output goes to a file beside the test's results. */
function run(args: string[], env: NodeJS.ProcessEnv, logFile: string) {
  const log = openSync(logFile, "a");
  const child = spawn(process.execPath, args, { env, stdio: ["ignore", log, log] });
  closeSync(log);
  return child;
}

async function stop(child: ChildProcess | undefined) {
  if (!child || child.exitCode !== null || child.signalCode !== null) return;
  const exited = once(child, "exit");
  child.kill("SIGTERM");
  await exited;
}

async function answers(url: string, child: ChildProcess, logFile: string) {
  await expect.poll(async () => {
    if (child.exitCode !== null) throw new Error(`Exited with ${child.exitCode}:\n${readFileSync(logFile, "utf8").slice(-3000)}`);
    return (await fetch(url).catch(() => null))?.ok ?? false;
  }, { message: `${url} answers`, timeout: 180_000 }).toBe(true);
}

test("a character pack's stills, live player and look control behave on the agent pages", async ({ browser }, testInfo) => {
  const port = await freePort();
  const pagePort = await freePort();
  const api = `http://127.0.0.1:${port}`;
  const board = `http://127.0.0.1:${pagePort}`;
  const home = await mkdtemp(path.join(tmpdir(), "character-pack-pages-"));
  const config = path.join(home, "config.json");
  const key = path.join(home, "master.key");
  await writeFile(key, randomBytes(32).toString("hex"), { mode: 0o600 });
  const database = await startEmbeddedPostgresTestDatabase("paperclip-character-pack-pages-");
  await writeFile(config, JSON.stringify({
    $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
    database: { mode: "postgres", connectionString: database.connectionString, backup: { enabled: false, intervalMinutes: 60, dir: path.join(home, "backups") } },
    logging: { mode: "file", logDir: path.join(home, "logs") },
    server: { deploymentMode: "local_trusted", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
    storage: { provider: "local_disk", localDisk: { baseDir: path.join(home, "storage") } },
    secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: key } },
    telemetry: { enabled: false }, updates: { checkEnabled: false },
  }));
  const env: NodeJS.ProcessEnv = { ...process.env, PAPERCLIP_E2E_CHARACTER_LIST: LIST };
  delete env.PAPERCLIP_CHARACTER_STILLS_DIR;
  let server: ChildProcess | undefined;
  let pages: ChildProcess | undefined;
  let starts = 0;
  const startServer = async (more: NodeJS.ProcessEnv = {}) => {
    await stop(server);
    const log = testInfo.outputPath(`server-${++starts}.log`);
    server = run(["--import", path.resolve("cli/node_modules/tsx/dist/loader.mjs"), "--import", path.join(HERE, "server-list.mjs"), "server/src/index.ts"], {
      ...env, ...more, NODE_ENV: "test", PORT: String(port), DATABASE_URL: database.connectionString,
      PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: config, PAPERCLIP_API_URL: api, PAPERCLIP_PUBLIC_URL: api,
      PAPERCLIP_DEPLOYMENT_MODE: "local_trusted", PAPERCLIP_BIND: "loopback", PAPERCLIP_OPEN_ON_LISTEN: "false",
      SERVE_UI: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false", PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_DB_BACKUP_ENABLED: "false",
    }, log);
    await answers(`${api}/api/health`, server, log);
    return log;
  };
  const context = await browser.newContext({ serviceWorkers: "block", viewport: DESKTOP, reducedMotion: "no-preference" });
  try {
    const pageLog = testInfo.outputPath("page.log");
    pages = run([path.join(HERE, "page.mjs"), path.join(home, "page"), String(pagePort), String(port)], { ...env, NODE_ENV: "production" }, pageLog);
    await answers(`${board}/`, pages, pageLog);

    const call = async (method: string, route: string, data?: object) => {
      const response = await context.request.fetch(`${api}/api/${route}`, { method, data });
      expect(response.ok(), `${method} ${route}: ${response.status()} ${await response.text()}`).toBe(true);
      return response.json();
    };

    await test.step("a server without the stills folder names the variable that is missing", async () => {
      const log = await startServer();
      expect((await context.request.get(`${api}/api/agent-avatars/${SET}/deep-tide/rest.png`)).status()).toBe(503);
      await expect.soft.poll(() => readFileSync(log, "utf8"), { message: "the server's log names the variable" })
        .toContain("PAPERCLIP_CHARACTER_STILLS_DIR is not set");
    });

    await startServer({ PAPERCLIP_CHARACTER_STILLS_DIR: HERE });
    const company = await call("POST", "companies", { name: "Faces" });
    const make = (name: string, characterVersion: string) =>
      call("POST", `companies/${company.id}/agents`, { name, role: "general", adapterType: "claude_local", runner: "legacy", adapterConfig: { command: "true" }, appearance: look(characterVersion) });
    const packed = await make("Moss", SET);
    const plain = await make("Fern", "cap-v1");
    const page = await context.newPage();
    const identity = (agent: { urlKey: string }) => `${board}/${company.issuePrefix}/agents/${agent.urlKey}/identity`;
    const control = page.getByRole("region", { name: "Look" });
    // by its text: a role query would not find it while it is out of sight
    const below = page.locator("main button", { hasText: "Advanced management" });

    await test.step("what stands below the control is out of sight until the control is in, for 3 seconds at most", async () => {
      await context.addInitScript(watchBelow);
      const shown = async () => (await page.waitForFunction(() => (window as { belowShown?: Shown }).belowShown, undefined, { timeout: 60_000 })).jsonValue() as Promise<Shown>;
      for (const size of [DESKTOP, PHONE]) {
        await page.setViewportSize(size);
        // As it loads by itself: what stands below comes into sight with the control, unless the 3 seconds ran out first.
        await page.goto(identity(packed));
        const loaded = await shown();
        expect.soft(loaded.control || loaded.afterMs >= 2_900, `came into sight ${JSON.stringify(loaded)}`).toBe(true);
        await expect(control).toBeVisible({ timeout: 60_000 });
        // With the pack's file held back, as when a download stalls. An agent on cap-v1 has no control to wait for.
        // The second does not depend on the size of the screen, so it is looked at once.
        for (const [agent, waits] of [[packed, true], [plain, false]] as const) {
          if (!waits && size === PHONE) continue;
          let release!: () => void;
          const held = new Promise<void>((done) => { release = done; });
          await context.route(PACK_FILE, async (route) => { await held; await route.continue(); });
          await page.goto(identity(agent));
          const first = await shown();
          expect.soft(first.control, "the pack's file is still out").toBe(false);
          if (waits) {
            expect.soft(first.afterMs, "kept out of sight for the 3 seconds").toBeGreaterThanOrEqual(2_900);
            await expect(below).toBeVisible({ timeout: 60_000 });
            await below.focus();
            await expect.soft(below, "then shown, and the keyboard reaches it").toBeFocused();
          } else {
            expect.soft(first.afterMs, "an agent on cap-v1 waits for nothing").toBeLessThan(1_000);
          }
          release();
          if (waits) await expect(control).toBeVisible();
          await context.unrouteAll({ behavior: "wait" });
        }
      }
      await page.setViewportSize(DESKTOP);
    });

    await test.step("an open page changes its live player with the agent's character set", async () => {
      const face = page.locator(".agent-header-character canvas[data-made-up-face]");
      for (const size of [DESKTOP, PHONE]) {
        await page.setViewportSize(size);
        await page.goto(identity(packed));
        await expect(face).toBeAttached({ timeout: 60_000 });
        await call("PATCH", `agents/${packed.id}`, { appearance: look("cap-v1") });
        await expect(page.locator(".agent-header-character img").first()).toHaveAttribute("src", /\/cap-v1\//);
        await expect.soft(face, "the pack's live face is gone from an agent on cap-v1").toHaveCount(0);
        await call("PATCH", `agents/${packed.id}`, { appearance: look(SET) });
        await expect(page.locator(".agent-header-character img").first()).toHaveAttribute("src", new RegExp(`/${SET}/`));
        await expect.soft(face, "and back again").toHaveCount(1);
      }
      await page.setViewportSize(DESKTOP);
    });

    await test.step("the new look mirrors Paperclip's own portrait and not a pack's still", async () => {
      await context.addInitScript(() => localStorage.setItem("paperclip.legacy-ui", "false"));
      for (const [size, name] of [[DESKTOP, "desktop"], [PHONE, "phone"]] as const) {
        await page.setViewportSize(size);
        await page.goto(`${board}/${company.issuePrefix}/agents/all`);
        const still = (version: string) => page.getByRole("main").locator(`img[src*="/api/agent-avatars/${version}/"]`).first();
        await expect(still("cap-v1")).toHaveCSS("transform", "matrix(-1, 0, 0, 1, 0, 0)");
        await expect.soft(still(SET), "the pack's still is not mirrored").toHaveCSS("transform", "none");
        await testInfo.attach(`new-look-list-${name}`, { body: await page.screenshot(), contentType: "image/png" });
      }
    });
  } finally {
    await context.close();
    for (const child of [server, pages]) await stop(child);
    await database.cleanup();
  }
});
