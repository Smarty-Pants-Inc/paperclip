import { spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test } from "@playwright/test";
import { startEmbeddedPostgresTestDatabase } from "../../packages/db/src/test-embedded-postgres.js";

// Ours. With the operator's tasks.privacy key, an archived private project takes no new task. The new-task window names
// the project that a draft or the project's own page brings along, says why the task cannot go there, and keeps the
// person's text until it goes to another project. The key is read when a server starts, so this needs its own server:
// first without the key, then with it, on one database and one address, as the person's browser sees it.
test.setTimeout(300_000);

const CLOSED = "This project is archived and private, so it takes no new tasks. Pick another project.";
const PRIVATE_PROJECT = "My private tasks";

async function ownServer({ float = false } = {}) {
  const socket = createServer().listen(0, "127.0.0.1");
  await once(socket, "listening");
  const address = socket.address();
  socket.close();
  await once(socket, "close");
  if (!address || typeof address === "string") throw new Error("Expected a loopback port");
  const origin = `http://127.0.0.1:${address.port}`;
  const home = await mkdtemp(path.join(tmpdir(), "archived-private-project-"));
  const config = path.join(home, "config.json");
  const key = path.join(home, "master.key");
  await writeFile(key, randomBytes(32).toString("hex"), { mode: 0o600 });
  const database = await startEmbeddedPostgresTestDatabase("paperclip-archived-private-project-");
  await writeFile(config, JSON.stringify({
    $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
    database: { mode: "postgres", connectionString: database.connectionString, backup: { enabled: false, intervalMinutes: 60, dir: path.join(home, "backups") } },
    logging: { mode: "file", logDir: path.join(home, "logs") },
    server: { deploymentMode: "local_trusted", exposure: "private", bind: "loopback", host: "127.0.0.1", port: address.port, serveUi: true },
    storage: { provider: "local_disk", localDisk: { baseDir: path.join(home, "storage") } },
    secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: key } },
    telemetry: { enabled: false }, updates: { checkEnabled: false },
  }));
  let stopServer = async () => {};
  return {
    origin,
    async start(hiddenSettings: string) {
      const theme = float ? ["--import", path.resolve("tests/e2e/float-theme.preload.mjs")] : [];
      const server = spawn(process.execPath, ["--import", path.resolve("cli/node_modules/tsx/dist/loader.mjs"), ...theme, "server/src/index.ts"], {
        stdio: "ignore",
        env: {
          ...process.env, NODE_ENV: "test", PORT: String(address.port), DATABASE_URL: database.connectionString,
          PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: config, PAPERCLIP_API_URL: origin, PAPERCLIP_PUBLIC_URL: origin,
          PAPERCLIP_DEPLOYMENT_MODE: "local_trusted", PAPERCLIP_BIND: "loopback", PAPERCLIP_OPEN_ON_LISTEN: "false",
          PAPERCLIP_UI_DEV_MIDDLEWARE: "false", PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_DB_BACKUP_ENABLED: "false",
          PAPERCLIP_HIDDEN_SETTINGS: hiddenSettings, ...(float ? { PAPERCLIP_UI_FLOAT: "true" } : {}),
        },
      });
      const exited = once(server, "exit");
      stopServer = async () => { server.kill("SIGTERM"); await exited; };
      await expect.poll(async () => {
        if (server.exitCode !== null) throw new Error(`The server exited: ${server.exitCode}`);
        return (await fetch(`${origin}/api/health`).catch(() => null))?.ok ?? false;
      }, { timeout: 120_000 }).toBe(true);
    },
    stop: () => stopServer(),
    /** Archives a project while no server runs, as another server on this database would. */
    async archive(project: { id: string; companyId: string }) {
      const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")(database.connectionString, { max: 1 });
      try { await sql`update projects set archived_at = now() where company_id = ${project.companyId} and id = ${project.id}`; } finally { await sql.end(); }
    },
    // The server's folder, with its logs, is kept.
    async end() { await stopServer(); await database.cleanup(); },
  };
}

test("the new-task window names an archived private project, says why it takes no task, and keeps the text", async ({ browser }, testInfo) => {
  const server = await ownServer();
  const context = await browser.newContext({ serviceWorkers: "block", viewport: { width: 1280, height: 900 } });
  try {
    await server.start("");
    const api = async (method: string, route: string, data?: object) => {
      const response = await context.request.fetch(`${server.origin}/api/${route}`, { method, data });
      expect(response.ok(), `${method} ${route}: ${response.status()} ${await response.text()}`).toBe(true);
      return response.json();
    };
    const company = await api("POST", "companies", { name: "Archive" });
    const tasks = async () => (await api("GET", `companies/${company.id}/issues`)) as Array<{ title: string; description: string | null; projectId: string | null; visibility: string }>;
    const website = await api("POST", `companies/${company.id}/projects`, { name: "Website" });
    // The product makes a person's own private project for their first private task.
    const oldTask = await api("POST", `companies/${company.id}/issues`, { title: "Old private task", visibility: "private" });
    const budget = await api("POST", `companies/${company.id}/projects`, { name: "Budget", visibility: "private" });
    const page = await context.newPage();
    const dialog = page.getByRole("dialog", { name: "New task", exact: true });
    const text = () => dialog.getByRole("textbox", { name: "editable markdown" });
    const project = () => dialog.locator('[data-slot="new-issue-compact-control"]').first();
    const send = dialog.getByRole("button", { name: "Create task", exact: true });
    const openWindow = async (route: string) => {
      await page.goto(`${server.origin}/${company.issuePrefix}/${route}`);
      await page.getByRole("main").getByRole("button", { name: "New Task", exact: true }).first().click();
      await expect(text()).toBeVisible();
    };
    const pick = async (name: string) => {
      await project().click();
      await page.getByRole("dialog", { name: "Select project", exact: true }).getByRole("button", { name, exact: true }).click();
    };
    /** Sends the text to the project now chosen; the window's own message says when the server has saved it. */
    const sendTo = async (projectId: string, description: string) => {
      await send.click();
      await expect(page.getByText(/^Created ARC-\d+$/).last()).toBeVisible({ timeout: 20_000 });
      expect((await tasks()).filter((task) => task.description === description).map((task) => [task.projectId, task.visibility])).toEqual([[projectId, "open"]]);
    };
    const oldProjectPage = `projects/${oldTask.projectId}/issues`;

    // Before the archive: a draft for the private project, left unsent.
    await openWindow(oldProjectPage);
    await expect(project()).toHaveText(PRIVATE_PROJECT);
    await text().fill("A draft from before the archive");
    await page.keyboard.press("Escape");
    await expect(dialog).toBeHidden();
    await expect.poll(() => page.evaluate(() => JSON.stringify(Object.entries(localStorage)))).toContain("A draft from before the archive");

    await server.stop();
    await server.start("tasks.privacy");
    await api("PATCH", `projects/${oldTask.projectId}`, { archivedAt: new Date().toISOString() });

    // The draft comes back with its project, and cannot be sent there.
    await openWindow("issues");
    await expect(text()).toHaveText("A draft from before the archive");
    await expect.soft(project(), "the window names the project the draft is for").toHaveText(PRIVATE_PROJECT);
    await expect.soft(dialog.getByRole("alert").filter({ hasText: CLOSED })).toBeVisible();
    await expect.soft(send).toBeDisabled();
    await page.screenshot({ path: testInfo.outputPath("draft.png") });
    await text().press("ControlOrMeta+Enter");
    await expect.soft(text()).toHaveText("A draft from before the archive");
    // The project is shown, and is not one to choose.
    await project().click();
    const list = page.getByRole("dialog", { name: "Select project", exact: true });
    await expect(list.getByRole("button", { name: "Website", exact: true })).toBeVisible();
    await expect(list.getByRole("button", { name: PRIVATE_PROJECT })).toHaveCount(0);
    await list.getByRole("button", { name: "Website", exact: true }).click();
    await expect(dialog.getByText(CLOSED)).toHaveCount(0);
    await sendTo(website.id, "A draft from before the archive");

    // The archived project's own page brings the project along too.
    await openWindow(oldProjectPage);
    await expect.soft(project(), "the window names the page's project").toHaveText(PRIVATE_PROJECT);
    await text().fill("Written on the archived project's page");
    await expect.soft(dialog.getByRole("alert").filter({ hasText: CLOSED })).toBeVisible();
    await expect.soft(send).toBeDisabled();
    await page.screenshot({ path: testInfo.outputPath("project-page.png") });
    await pick("Website");
    await expect(text()).toHaveText("Written on the archived project's page");
    await sendTo(website.id, "Written on the archived project's page");

    // A task sent while the server is away, to a project that is archived before the server is back: the server refuses
    // it, the window returns with the text, and the task can go to another project without a private mark in its way.
    await openWindow(`projects/${budget.id}/issues`);
    await expect(project()).toHaveText("Budget");
    await text().fill("Sent while the server was away");
    await server.stop();
    await send.click();
    await expect(dialog.getByText("Sending when reconnected")).toBeVisible({ timeout: 20_000 });
    await server.archive(budget);
    await server.start("tasks.privacy");
    await expect(dialog.getByRole("alert").filter({ hasText: CLOSED })).toBeVisible({ timeout: 90_000 });
    await expect(text()).toHaveText("Sent while the server was away");
    await expect(project()).toHaveText("Budget");
    await page.screenshot({ path: testInfo.outputPath("refused.png") });
    await pick("Website");
    await sendTo(website.id, "Sent while the server was away");

    // Nothing new went into the archived projects, and an old task there still opens. Its own sub-task window says no too.
    expect((await tasks()).filter((task) => task.projectId !== website.id).map((task) => task.title)).toEqual(["Old private task"]);
    await page.goto(`${server.origin}/${company.issuePrefix}/issues/${oldTask.identifier}`);
    await expect(page.getByTestId("issue-detail-header").getByRole("heading", { name: "Old private task", exact: true })).toBeVisible();
    await page.getByRole("button", { name: "More task actions" }).last().click();
    await page.getByText("Add subtask", { exact: true }).click();
    const subtask = page.getByRole("dialog", { name: "New sub-task", exact: true });
    await expect(subtask.getByRole("alert")).toHaveText("The parent task is in an archived private project, so it takes no new sub-tasks.");
    await expect(subtask.getByRole("button", { name: "Create sub-task", exact: true })).toBeDisabled();
  } finally {
    await context.close();
    await server.end();
  }
});

// The window in the Float look asks first only for what should get done. A closed project is chosen among the other
// fields, so they are there without asking, and Start waits as the writing field's own send button does.
test("in the Float look Start waits for a closed project, and the other fields are there to choose another", async ({ browser }, testInfo) => {
  const server = await ownServer({ float: true });
  const context = await browser.newContext({ serviceWorkers: "block", viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true });
  try {
    await server.start("");
    const api = async (method: string, route: string, data?: object) => {
      const response = await context.request.fetch(`${server.origin}/api/${route}`, { method, data });
      expect(response.ok(), `${method} ${route}: ${response.status()} ${await response.text()}`).toBe(true);
      return response.json();
    };
    const company = await api("POST", "companies", { name: "Archive" });
    const books = await api("POST", `companies/${company.id}/projects`, { name: "Books", visibility: "private" });
    const page = await context.newPage();
    const dialog = page.getByRole("dialog", { name: "New task", exact: true });
    const text = () => dialog.getByRole("textbox", { name: "editable markdown" });
    const start = dialog.getByRole("button", { name: /^(Start|Create)$/ });
    const openWindow = async (route: string) => {
      await page.goto(`${server.origin}/${company.issuePrefix}/${route}`);
      await expect(page.locator("html[data-ui-float]")).toHaveCount(1);
      await page.getByRole("main").getByRole("button", { name: /^new task$/i }).first().click();
      await expect(text()).toBeVisible();
    };

    await openWindow(`projects/${books.id}/issues`);
    await expect(dialog.getByText(/In Books/)).toBeVisible();
    await text().fill("Close the year");
    await dialog.getByRole("button", { name: "Cancel", exact: true }).click();
    await expect(dialog).toBeHidden();
    await expect.poll(() => page.evaluate(() => JSON.stringify(Object.entries(localStorage)))).toContain("Close the year");

    await server.stop();
    await server.start("tasks.privacy");
    await api("PATCH", `projects/${books.id}`, { archivedAt: new Date().toISOString() });

    await openWindow("issues");
    await expect(text()).toHaveText("Close the year");
    await expect(dialog.getByRole("alert").filter({ hasText: CLOSED })).toBeVisible();
    await expect(start).toBeDisabled();
    const project = dialog.locator('[data-slot="new-issue-compact-control"]').first();
    await expect(project).toBeVisible();
    await expect(dialog.getByRole("button", { name: "More options" })).toHaveCount(0);
    await page.screenshot({ path: testInfo.outputPath("float-closed.png") });
    await project.click();
    await page.getByRole("dialog", { name: "Select project", exact: true }).getByRole("button", { name: "No project", exact: true }).click();
    await expect(dialog.getByText(CLOSED)).toHaveCount(0);
    await expect(start).toBeEnabled();
    await start.click();
    await expect(dialog).toBeHidden({ timeout: 20_000 });
    await expect.poll(async () => ((await api("GET", `companies/${company.id}/issues`)) as Array<{ title: string; description: string | null; projectId: string | null }>)
      .filter((task) => task.description === "Close the year" || task.title === "Close the year").map((task) => task.projectId)).toEqual([null]);
  } finally {
    await context.close();
    await server.end();
  }
});
