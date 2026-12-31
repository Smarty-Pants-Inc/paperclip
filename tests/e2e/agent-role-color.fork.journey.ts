import { spawn, type ChildProcess } from "node:child_process";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { closeSync, openSync, readFileSync } from "node:fs";
import { mkdtemp, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test, type Locator, type Page } from "@playwright/test";
import { startEmbeddedPostgresTestDatabase } from "../../packages/db/src/test-embedded-postgres.js";
import { AGENT_PALETTE_IDS } from "../../packages/shared/src/agent-appearance.js";
import { PACK_CHARACTER_SETS } from "../../packages/shared/src/character-sets.js";
import { AGENT_ROLES } from "../../packages/shared/src/constants.js";
import { MADE_UP_CHARACTER_SETS } from "./agent-role-color/made-up-character-sets.js";

// Ours. A character pack can give each role a palette, so that an agent's colour says its job. The list of sets and
// palettes is compiled into the server and the page, and the fork's own list is empty, so this flow runs its own
// servers and builds its own pages, each with the list it needs, on one database: first without a list, then with one,
// then without one of its sets, then with it again. No file of the checkout and nothing in server/ui-dist is written.
//
// The list is made up (agent-role-color/made-up-character-sets.ts). PAPERCLIP_E2E_REAL_CHARACTER_SETS=1 takes the
// checkout's own packages/shared/src/character-sets.ts instead, for a build that brought a pack; the pack's stills are
// then found as that build finds them. Every expected colour comes from the list in use.
test.setTimeout(600_000);

type CharacterSets = typeof PACK_CHARACTER_SETS;
type Appearance = { schemaVersion: 1; characterVersion: string; paletteId: string };
type Saved = { id: string; urlKey: string; role: string; status: string; appearance: Appearance };

const REAL = process.env.PAPERCLIP_E2E_REAL_CHARACTER_SETS === "1";
const LIST: CharacterSets = REAL ? PACK_CHARACTER_SETS : MADE_UP_CHARACTER_SETS;
const NO_LIST: CharacterSets = { versions: [], defaultVersion: null };
const HERE = path.resolve("tests/e2e/agent-role-color");
const DESKTOP = { width: 1280, height: 900 };
const PHONE = { width: 390, height: 844 };

/** What the list in use says, and the choices the flow makes from it. */
function fromList() {
  const set = LIST.defaultVersion;
  const extraSet = LIST.versions.find((version) => version !== set);
  const palettes = LIST.rolePalettes ?? {};
  const general = palettes.general;
  const otherRole = ["engineer", ...AGENT_ROLES].find((role) => palettes[role] && palettes[role] !== general);
  // A look that no role gives, so that a server which recolours it cannot pass by chance.
  const chosen = [...AGENT_PALETTE_IDS].reverse().find((palette) => !Object.values(palettes).includes(palette));
  if (!set || !extraSet || !general || !otherRole || !chosen) {
    throw new Error("The list in use needs a default set, one more set, palettes for two roles and a palette no role has");
  }
  return { set, extraSet, general, otherRole, other: palettes[otherRole]!, chosen };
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
  }, { message: `${url} answers`, timeout: 120_000 }).toBe(true);
}

/** One database and one server address; the list a server or a page holds is given when it is started or built. */
async function ownInstance(logPath: (name: string) => string) {
  const port = await freePort();
  const origin = `http://127.0.0.1:${port}`;
  const home = await mkdtemp(path.join(tmpdir(), "agent-role-color-"));
  const config = path.join(home, "config.json");
  const key = path.join(home, "master.key");
  await writeFile(key, randomBytes(32).toString("hex"), { mode: 0o600 });
  const database = await startEmbeddedPostgresTestDatabase("paperclip-agent-role-color-");
  await writeFile(config, JSON.stringify({
    $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
    database: { mode: "postgres", connectionString: database.connectionString, backup: { enabled: false, intervalMinutes: 60, dir: path.join(home, "backups") } },
    logging: { mode: "file", logDir: path.join(home, "logs") },
    server: { deploymentMode: "local_trusted", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
    storage: { provider: "local_disk", localDisk: { baseDir: path.join(home, "storage") } },
    secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: key } },
    telemetry: { enabled: false }, updates: { checkEnabled: false },
  }));
  const env = (list: CharacterSets): NodeJS.ProcessEnv => ({
    ...process.env, PAPERCLIP_E2E_CHARACTER_LIST: JSON.stringify(list),
    ...(REAL ? {} : { PAPERCLIP_CHARACTER_STILLS_DIR: HERE }),
  });
  let server: ChildProcess | undefined;
  let starts = 0;
  const pages: ChildProcess[] = [];
  return {
    origin,
    async start(list: CharacterSets) {
      await stop(server);
      const log = logPath(`server-${++starts}.log`);
      server = run(["--import", path.resolve("cli/node_modules/tsx/dist/loader.mjs"), "--import", path.join(HERE, "server-list.mjs"), "server/src/index.ts"], {
        ...env(list), NODE_ENV: "test", PORT: String(port), DATABASE_URL: database.connectionString,
        PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: config, PAPERCLIP_API_URL: origin, PAPERCLIP_PUBLIC_URL: origin,
        PAPERCLIP_DEPLOYMENT_MODE: "local_trusted", PAPERCLIP_BIND: "loopback", PAPERCLIP_OPEN_ON_LISTEN: "false",
        SERVE_UI: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false", PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_DB_BACKUP_ENABLED: "false",
      }, log);
      await answers(`${origin}/api/health`, server, log);
    },
    /** Builds the board with this list and serves it; returns the address a person opens. */
    async page(list: CharacterSets, name: string) {
      const pagePort = await freePort();
      const log = logPath(`page-${name}.log`);
      const child = run([path.join(HERE, "page.mjs"), path.join(home, `page-${name}`), String(pagePort), String(port)],
        { ...env(list), NODE_ENV: "production" }, log);
      pages.push(child);
      await answers(`http://127.0.0.1:${pagePort}/`, child, log);
      return `http://127.0.0.1:${pagePort}`;
    },
    // The server's folder, with its storage and logs, is kept.
    async end() {
      for (const child of [server, ...pages]) await stop(child);
      await database.cleanup();
    },
  };
}

const still = (scope: Locator) => scope.locator('[data-slot="agent-avatar"] img');

/** The picture a person sees: its address names the set and the palette, and it has loaded. */
async function wears(image: Locator, set: string, palette: string) {
  // Longer than usual: the server starts its drawing process at the first picture asked for, and gives each one 15 seconds.
  const timeout = 60_000;
  await expect(image).toHaveAttribute("src", new RegExp(`^/api/agent-avatars/${set}/${palette}/`), { timeout });
  await expect(image).toBeVisible({ timeout });
  await expect.poll(() => image.evaluate((node) => (node as HTMLImageElement).naturalWidth), { message: "the picture has loaded", timeout }).toBeGreaterThan(0);
}

/** A change sent from the open page, with that page's own sign-in. */
async function fromPage(page: Page, route: string, data: object) {
  const answer = await page.evaluate(async ({ route, data }) => {
    const response = await fetch(`/api/${route}`, { method: "PATCH", headers: { "content-type": "application/json" }, body: JSON.stringify(data) });
    return { ok: response.ok, status: response.status, text: await response.text() };
  }, { route, data });
  expect(answer.ok, `PATCH ${route}: ${answer.status} ${answer.text}`).toBe(true);
}

test("an agent wears the colour of its role, and a chosen look is not lost", async ({ browser }, testInfo) => {
  const { set, extraSet, general, otherRole, other, chosen } = fromList();
  const instance = await ownInstance((name) => testInfo.outputPath(name));
  const context = await browser.newContext({ serviceWorkers: "block", viewport: DESKTOP, reducedMotion: "reduce" });
  try {
    const [plain, listed] = await Promise.all([instance.page(NO_LIST, "without-list"), instance.page(LIST, "with-list")]);
    await instance.start(NO_LIST);
    const api = async (method: string, route: string, data?: object) => {
      const response = await context.request.fetch(`${instance.origin}/api/${route}`, { method, data });
      expect(response.ok(), `${method} ${route}: ${response.status()} ${await response.text()}`).toBe(true);
      return response.json();
    };
    /** Whether the running server knows the set: it draws stills only of sets on its list. */
    const serves = async (version: string) =>
      (await context.request.get(`${instance.origin}/api/agent-avatars/${version}/${general}/rest.png`)).status();

    const company = await api("POST", "companies", { name: "Colors" });
    const saved = async (id: string): Promise<Saved> => api("GET", `agents/${id}?companyId=${company.id}`);
    const make = async (name: string, role: string, appearance?: Appearance): Promise<Saved> =>
      api("POST", `companies/${company.id}/agents`, { name, role, adapterType: "process", ...(appearance ? { appearance } : {}) });
    const look = (characterVersion: string, paletteId: string): Appearance => ({ schemaVersion: 1, characterVersion, paletteId });

    const page = await context.newPage();
    const shot = async (name: string) => {
      await testInfo.attach(name, { body: await page.screenshot({ path: testInfo.outputPath(`${name}.png`) }), contentType: "image/png" });
    };
    const header = (name: string) => still(page.getByRole("img", { name: `${name} avatar`, exact: true }));
    const row = (name: string) => still(page.getByRole("main").locator(".agent-roster-pin-row").filter({ hasText: name }));
    /** The agent's own page and its row in the list, as a person opens them. */
    const bothShow = async (at: string, agent: Saved, name: string, version: string, palette: string, picture: string) => {
      await page.goto(`${at}/${company.issuePrefix}/agents/${agent.urlKey}`);
      await wears(header(name), version, palette);
      await shot(`${picture}-page`);
      await page.goto(`${at}/${company.issuePrefix}/agents/all`);
      await wears(row(name), version, palette);
      await shot(`${picture}-list`);
    };

    await make("Lead", "ceo");

    const waiting = await test.step("without a list, a change of role leaves the colour alone", async () => {
      expect(await serves(set), "this server has no list").toBe(400);
      const agent = await make("Moss", "general", look("cap-v1", chosen));
      await bothShow(plain, agent, "Moss", "cap-v1", chosen, "01-without-list-before");
      await fromPage(page, `agents/${agent.id}`, { role: otherRole });
      expect(await saved(agent.id)).toMatchObject({ role: otherRole, appearance: look("cap-v1", chosen) });
      await bothShow(plain, agent, "Moss", "cap-v1", chosen, "02-without-list-new-role");

      // A hire that still waits for approval when the server gets its list.
      await api("PATCH", `companies/${company.id}`, { requireBoardApprovalForNewAgents: true });
      const hire = await api("POST", `companies/${company.id}/agent-hires`,
        { name: "Reed", role: "general", adapterType: "process", appearance: look("cap-v1", chosen) });
      await api("PATCH", `companies/${company.id}`, { requireBoardApprovalForNewAgents: false });
      expect(hire.agent).toMatchObject({ status: "pending_approval", appearance: look("cap-v1", chosen) });
      return hire.agent as Saved;
    });

    await instance.start(LIST);
    expect(await serves(set), "this server has the list").toBe(200);

    await test.step("a hire that waits for approval keeps its look when its unchanged role is saved", async () => {
      await page.goto(`${listed}/${company.issuePrefix}/agents/all`);
      await fromPage(page, `agents/${waiting.id}`, { role: "general" });
      expect.soft(await saved(waiting.id), "the waiting hire's look").toMatchObject({ status: "pending_approval", role: "general", appearance: look("cap-v1", chosen) });
    });

    const fern = await test.step("a new agent has the colour of the role general", async () => {
      await page.goto(`${listed}/${company.issuePrefix}/agents/all`);
      await page.getByRole("main").getByRole("button", { name: "New Agent", exact: true }).click();
      const dialog = page.getByRole("dialog");
      await expect(dialog.getByRole("heading", { name: "Meet your next agent" })).toBeVisible();
      // The window shows a new agent asleep and grey until it is saved, whatever its palette. So the colour the window
      // holds for it shows in what it sends with the name, and on screen from the moment the agent is saved.
      await wears(still(dialog), set, "muted-dream");
      await shot("03-new-agent-window");
      await page.setViewportSize(PHONE);
      await wears(still(dialog), set, "muted-dream");
      await shot("03-new-agent-window-phone");
      await page.setViewportSize(DESKTOP);
      await dialog.getByRole("textbox", { name: "Agent name" }).fill("Fern");
      const sent = page.waitForRequest((request) => request.method() === "POST" && new URL(request.url()).pathname === `/api/companies/${company.id}/agents`);
      await dialog.getByRole("button", { name: "Choose adapter", exact: true }).click();
      // Soft, so that a failing run goes on to the colour a person sees.
      expect.soft((await sent).postDataJSON(), "the look the window sends for the new agent").toMatchObject({ role: "general", appearance: look("cap-v1", general) });
      await dialog.locator('label:has(input[value="gemini_local"])').click();
      await dialog.getByRole("button", { name: "Configure agent" }).click();
      // The page has two buttons of this name. The header's only leads to this page; the one in the note finishes the setup.
      const note = page.getByText("Finish agent setup", { exact: true }).locator("xpath=ancestor::*[.//button][1]");
      await note.getByRole("button", { name: "Finish setup", exact: true }).click();
      await expect(page.getByText("Finish agent setup", { exact: true })).toBeHidden({ timeout: 30_000 });
      await wears(still(page.getByRole("main").locator("header")), set, general);
      await shot("04-new-agent-saved");
      const agents = (await api("GET", `companies/${company.id}/agents`)) as Array<Saved & { name: string }>;
      const agent = agents.find((candidate) => candidate.name === "Fern")!;
      expect(await saved(agent.id)).toMatchObject({ role: "general", appearance: look("cap-v1", general) });
      await bothShow(listed, agent, "Fern", set, general, "05-new-agent");
      return agent;
    });

    await test.step("a hire through the API gets the colour of its role, whatever palette came with it", async () => {
      // The window above already sends the role's palette. This hire sends another one, so the colour comes from the server.
      const agent = await make("Wren", otherRole, look("cap-v1", chosen));
      expect.soft(await saved(agent.id), "the look the server saves for the hire").toMatchObject({ role: otherRole, appearance: look("cap-v1", other) });
      await bothShow(listed, agent, "Wren", set, other, "05-hired-through-the-api");
    });

    await test.step("a change of role gives the new role's colour", async () => {
      // No screen changes an agent's role, so this one change goes through the API with the page's own sign-in.
      await fromPage(page, `agents/${fern.id}`, { role: otherRole });
      expect(await saved(fern.id)).toMatchObject({ role: otherRole, appearance: look("cap-v1", other) });
      await bothShow(listed, fern, "Fern", set, other, "06-new-role");
      await page.setViewportSize(PHONE);
      await bothShow(listed, fern, "Fern", set, other, "07-new-role-phone");
      await page.setViewportSize(DESKTOP);
    });

    await test.step("a chosen look survives a server that lacks its set", async () => {
      const agent = await make("Sage", "general", look(extraSet, chosen));
      expect(await saved(agent.id)).toMatchObject({ appearance: look(extraSet, chosen) });
      await bothShow(listed, agent, "Sage", extraSet, chosen, "08-chosen-look");

      await instance.start({ ...LIST, versions: LIST.versions.filter((version) => version !== extraSet) });
      expect([await serves(set), await serves(extraSet)], "this server lacks only the one set").toEqual([200, 400]);
      await fromPage(page, `agents/${agent.id}`, { role: otherRole });

      await instance.start(LIST);
      expect(await serves(extraSet), "the set is back").toBe(200);
      expect.soft(await saved(agent.id), "the chosen look").toMatchObject({ role: otherRole, appearance: look(extraSet, chosen) });
      await bothShow(listed, agent, "Sage", extraSet, chosen, "09-chosen-look-kept");
    });
  } finally {
    await context.close();
    await instance.end();
  }
});
