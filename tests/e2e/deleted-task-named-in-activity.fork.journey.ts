import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test, type APIRequestContext, type BrowserContext, type Page } from "@playwright/test";

// Ours. After a task is deleted, the pages say who deleted which task, to the owner and to a member who did not delete
// it. The deletion of a task the member could not read is not on the dashboard, and is named nowhere.
// Real sign-in needs its own server: the shared one trusts every caller as the same person.
test.setTimeout(300_000);

async function authenticatedServer() {
  const socket = createServer().listen(0, "127.0.0.1");
  await once(socket, "listening");
  const address = socket.address();
  socket.close();
  await once(socket, "close");
  if (!address || typeof address === "string") throw new Error("Expected a loopback port");
  const origin = `http://127.0.0.1:${address.port}`;
  const home = await mkdtemp(path.join(tmpdir(), "deleted-task-"));
  const config = path.join(home, "config.json");
  const server = spawn(process.execPath, ["--import", path.resolve("cli/node_modules/tsx/dist/loader.mjs"), "tests/e2e/start-e2e-server.ts"], {
    stdio: "ignore",
    env: {
      ...process.env, NODE_ENV: "test", PORT: String(address.port), PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: config,
      PAPERCLIP_API_URL: origin, PAPERCLIP_BIND: "loopback", PAPERCLIP_DEPLOYMENT_MODE: "authenticated",
      PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", PAPERCLIP_E2E_BUILD_UI: "0", PAPERCLIP_OPEN_ON_LISTEN: "false",
      PAPERCLIP_UI_DEV_MIDDLEWARE: "false", BETTER_AUTH_SECRET: randomUUID(),
    },
  });
  const exited = once(server, "exit");
  return { origin, config, server, async stop() {
    server.kill("SIGTERM");
    await Promise.race([exited, new Promise<void>(resolve => setTimeout(resolve, 5000))]);
    if (server.exitCode === null) server.kill("SIGKILL");
    await exited;
    // The agent's files live under the server's home, so the folder is kept, not removed.
  } };
}

test("after a delete, the pages say who deleted which task, and name no task that others could not read", async ({ browser }, info) => {
  const { origin, config, server, stop } = await authenticatedServer();
  const contexts: BrowserContext[] = [];
  const send = async (request: APIRequestContext, method: "POST" | "PATCH" | "DELETE", route: string, data?: object) => {
    const response = await request.fetch(`${origin}/api/${route}`, { method, headers: { Origin: origin }, data });
    expect(response.ok(), `${method} ${route}: ${response.status()} ${await response.text()}`).toBe(true);
    return response.json();
  };
  const signedIn = async (name: string) => {
    const context = await browser.newContext({
      serviceWorkers: "block", viewport: { width: 1280, height: 900 },
      recordVideo: process.env.FILM_DELETED_TASK ? { dir: info.outputPath(name.split(" ")[0]!) } : undefined,
    });
    contexts.push(context);
    await send(context.request, "POST", "auth/sign-up/email", { name, email: `${randomUUID()}@example.invalid`, password: randomUUID() });
    return context;
  };
  const accept = (request: APIRequestContext, url: string) =>
    send(request, "POST", `invites/${new URL(url, origin).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
  const picture = async (page: Page, name: string) =>
    info.attach(name, { body: await page.screenshot(), contentType: "image/png" });

  try {
    await expect.poll(async () => {
      if (server.exitCode !== null) throw new Error(`Authenticated server exited: ${server.exitCode}`);
      const response = await fetch(`${origin}/api/health`).catch(() => null);
      return response?.ok && (await response.json()).deploymentMode;
    }, { timeout: 90_000 }).toBe("authenticated");

    const ownerContext = await signedIn("Olga Owner");
    const owner = ownerContext.request;
    const bootstrap = execFileSync(process.platform === "win32" ? "pnpm.cmd" : "pnpm", [
      "--filter", "@paperclipai/db", "exec", "tsx", path.resolve("packages/db/scripts/create-auth-bootstrap-invite.ts"),
      "--config", config, "--base-url", origin,
    ], { encoding: "utf8" }).trim();
    await accept(owner, bootstrap);
    // Before any page opens: a page keeps the switches it has read.
    await send(owner, "PATCH", "instance/settings/experimental", { enableConferenceRoomChat: true });
    const company = await send(owner, "POST", "companies", { name: "Figures" });
    const scope = `companies/${company.id}`;
    const agent = await send(owner, "POST", `${scope}/agents`, {
      name: "Helper", adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", ""] },
      runtimeConfig: { heartbeat: { enabled: false } },
    });
    const memberContext = await signedIn("Tom Member");
    const invite = await send(owner, "POST", `${scope}/invites`, { allowedJoinTypes: "human", humanRole: "operator" });
    await accept(memberContext.request, invite.inviteUrl);

    const create = (title: string, more: object = {}) =>
      send(owner, "POST", `${scope}/issues`, { title, status: "backlog", ...more });
    const stays = await create("June figures");
    const open = await create("April figures");
    const closed = await create("Closed plans", { visibility: "private" });
    const byAgent = await create("Made by mistake");
    expect((await memberContext.request.get(`${origin}/api/issues/${open.id}`)).status()).toBe(200);
    expect((await memberContext.request.get(`${origin}/api/issues/${closed.id}`)).status()).toBe(404);

    const { token } = await send(owner, "POST", `agents/${agent.id}/keys`, { name: "journey" });
    const agentDelete = await fetch(`${origin}/api/issues/${byAgent.id}`, { method: "DELETE", headers: { authorization: `Bearer ${token}` } });
    expect(agentDelete.status, await agentDelete.text()).toBe(200);
    await send(owner, "DELETE", `issues/${closed.id}`);
    await send(owner, "DELETE", `issues/${open.id}`);

    // As the member, ask the server directly: the closed task is in no answer of the company's list.
    const listed = await memberContext.request.get(`${origin}/api/${scope}/activity?limit=200`);
    expect(listed.status()).toBe(200);
    const listText = await listed.text();
    for (const hidden of [closed.id, closed.identifier, closed.title]) expect(listText).not.toContain(hidden);

    const url = (page: string) => `${origin}/${company.issuePrefix}/${page}`;
    const noTrace = async (page: Page) => {
      await expect(page.getByText(closed.title)).toHaveCount(0);
      // A delete removes the words of the tasks that everyone could read, too.
      for (const gone of [open.title, byAgent.title]) await expect(page.getByText(gone)).toHaveCount(0);
      await expect(page.getByText(closed.identifier)).toHaveCount(0);
      // The task has no page any more, so nothing leads to it.
      await expect(page.locator(`a[href*="/issues/${open.identifier}"], a[href*="${open.id}"]`)).toHaveCount(0);
    };

    const dashboard = async (page: Page, name: string) => test.step(`${name}: the dashboard`, async () => {
      await page.goto(url("dashboard"));
      const line = page.locator(".dashboard-list-row", { hasText: "Olga Owner deleted" }).filter({ hasText: open.identifier });
      await expect(line).toHaveCount(1);
      await expect(line).toContainText("a task");
      await expect(line).toContainText(open.identifier);
      await expect(page.locator(".dashboard-list-row", { hasText: "Helper deleted" })).toContainText(byAgent.identifier);
      // Only the one that everyone could read; the closed one is not there, not even without a number.
      await expect(page.locator(".dashboard-list-row", { hasText: "Olga Owner deleted" })).toHaveCount(1);
      await noTrace(page);
      await line.scrollIntoViewIfNeeded();
      await picture(page, `${name}, dashboard`);
    });
    const activity = async (page: Page, name: string) => test.step(`${name}: the Activity page`, async () => {
      await page.goto(url("activity"));
      const line = page.locator("li", { hasText: open.identifier }).filter({ hasText: "issue.deleted" });
      await expect(line).toHaveCount(1);
      await expect(line).toContainText("Olga Owner");
      // The closed task's deletion keeps its entry here, without a number.
      await expect(page.locator("li", { hasText: "issue.deleted" })).toHaveCount(3);
      // A task that is still there keeps its link.
      await expect(page.locator(`a[href$="/issues/${stays.identifier}"]`).first()).toBeVisible();
      await noTrace(page);
      await picture(page, `${name}, Activity page`);
    });
    const sizes = [["computer", { width: 1280, height: 900 }], ["phone", { width: 390, height: 844 }]] as const;

    for (const [who, context] of [["owner", ownerContext], ["member", memberContext]] as const) {
      const page = await context.newPage();
      for (const [size, viewport] of sizes) {
        await page.setViewportSize(viewport);
        await dashboard(page, `${who}, ${size}`);
        await activity(page, `${who}, ${size}`);
      }
      await page.close();
    }

    const page = await ownerContext.newPage();
    await test.step("owner: the agent's own audit", async () => {
      await page.goto(url(`agents/${agent.id}/audit`));
      await expect(page.locator("li", { hasText: byAgent.identifier }).filter({ hasText: "issue.deleted" })).toHaveCount(1);
      await expect(page.locator(`a[href*="/issues/${byAgent.identifier}"]`)).toHaveCount(0);
      await picture(page, "owner, agent audit");
    });
    await test.step("owner: the feed beside the conference room", async () => {
      await page.goto(url("board-chat"));
      await page.getByRole("button", { name: "filter by" }).click();
      await page.getByRole("menuitemcheckbox", { name: "Show all activity" }).click();
      await page.keyboard.press("Escape");
      const line = page.locator('[data-fc="card"]', { hasText: "deleted" }).filter({ hasText: open.identifier });
      await expect(line).toHaveCount(1);
      await noTrace(page);
      await picture(page, "owner, conference room");
    });

    // The two other looks. Each gets a browser of its own, because a page keeps the look it started with.
    const sameOwner = async () => {
      const context = await browser.newContext({ serviceWorkers: "block", viewport: sizes[0][1] });
      contexts.push(context);
      await context.addCookies(await ownerContext.cookies());
      return context;
    };
    const newLook = await sameOwner();
    await newLook.addInitScript(() => localStorage.setItem("paperclip.legacy-ui", "false"));
    const newLookPage = await newLook.newPage();
    for (const [size, viewport] of sizes) {
      await newLookPage.setViewportSize(viewport);
      await dashboard(newLookPage, `owner, new look, ${size}`);
      await activity(newLookPage, `owner, new look, ${size}`);
    }
    await send(owner, "PATCH", "instance/settings/experimental", { enableStreamlinedUi: false });
    await activity(await (await sameOwner()).newPage(), "owner, classic shell");
  } finally {
    // Settled, not all: after a timeout a context is closed already, and the server must stop all the same.
    await Promise.allSettled(contexts.map(context => context.close()));
    await stop();
  }
});
