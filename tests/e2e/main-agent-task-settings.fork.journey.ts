import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test, type Browser, type Page } from "@playwright/test";
import { removeTestHome } from "../helpers/remove-test-home.js";

// Two people sign in here, the owner of a main agent and a colleague. The shared local board is an instance admin, who
// may choose every setting, so each case needs its own authenticated server.
async function authenticatedServer() {
  const socket = createServer().listen(0, "127.0.0.1");
  await once(socket, "listening");
  const address = socket.address();
  socket.close();
  await once(socket, "close");
  if (!address || typeof address === "string") throw new Error("Expected a loopback port");
  const origin = `http://127.0.0.1:${address.port}`;
  const home = await mkdtemp(path.join(tmpdir(), "task-settings-"));
  const server = spawn(process.execPath, [
    "--import", path.resolve("cli/node_modules/tsx/dist/loader.mjs"),
    "--input-type=module", "-e", 'await import("./tests/e2e/start-e2e-server.ts"); process.send("ready");',
  ], {
    stdio: ["ignore", "ignore", "inherit", "ipc"],
    env: {
      ...process.env, NODE_ENV: "test", PORT: String(address.port), PAPERCLIP_HOME: home,
      PAPERCLIP_CONFIG: path.join(home, "config.json"), PAPERCLIP_API_URL: origin,
      PAPERCLIP_BIND: "loopback", PAPERCLIP_DEPLOYMENT_MODE: "authenticated",
      PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", PAPERCLIP_AUTH_DISABLE_SIGN_UP: "false",
      PAPERCLIP_E2E_BUILD_UI: "0", PAPERCLIP_OPEN_ON_LISTEN: "false",
      PAPERCLIP_UI_DEV_MIDDLEWARE: "false", BETTER_AUTH_SECRET: randomUUID(),
    },
  });
  const exited = once(server, "exit");
  return {
    origin,
    ready: Promise.race([once(server, "message"), exited]),
    async stop() {
      server.kill("SIGTERM");
      await exited;
      removeTestHome(home);
    },
  };
}

type Settings = { adapterConfig: Record<string, unknown> };

/** An owner with a main agent and an ordinary agent, and a colleague who is a member of the same organization. */
async function organization(browser: Browser) {
  const server = await authenticatedServer();
  const { origin } = server;
  const viewer = async () => {
    const page = await browser.newPage({ serviceWorkers: "block", viewport: { width: 1440, height: 1000 } });
    await page.route("**/api/announcements/current", route => route.fulfill({ json: null }));
    return page;
  };
  const owner = await viewer(), colleague = await viewer();
  const close = () => Promise.all([owner.close(), colleague.close()]).finally(() => server.stop());
  async function send(page: Page, method: "POST" | "PUT" | "PATCH", route: string, data: object = {}) {
    const response = await page.request.fetch(`${origin}/api/${route}`, { method, headers: { Origin: origin }, data });
    expect(response.ok(), `${method} ${route.split("/")[0]}: ${response.status()}`).toBe(true);
    return response.json();
  }
  const signUp = (page: Page, name: string) => send(page, "POST", "auth/sign-up/email",
    { name, email: `${randomUUID()}@example.test`, password: randomUUID() });
  try {
    expect(await server.ready).toEqual(["ready"]);
    await signUp(owner, "Ari Owner");
    await send(owner, "POST", "bootstrap/claim");
    // A task's Activity tab belongs to the classic task page.
    await send(owner, "PATCH", "instance/settings/experimental", { enableClassicTaskInterface: true });
    const company = await send(owner, "POST", "companies", { name: "Amber Studio" });
    const hire = (name: string) => send(owner, "POST", `companies/${company.id}/agents`, {
      name, adapterType: "claude_local", runner: "legacy", adapterConfig: { env: { ANTHROPIC_API_KEY: "task-settings-fixture-key" } },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
    });
    const mainAgent = await hire("Garden Guide"), worker = await hire("Trail Guide");
    // A person's first hire is their main agent.
    const choice = await owner.request.get(`${origin}/api/companies/${company.id}/primary-agent/me`);
    expect(await choice.json()).toMatchObject({ primaryAgentId: mainAgent.id });
    const invite = await send(owner, "POST", `companies/${company.id}/invites`, { allowedJoinTypes: "human", humanRole: "operator" });
    await signUp(colleague, "Morgan Colleague");
    await send(colleague, "POST", `invites/${invite.token}/accept`, { requestType: "human" });
    for (const page of [owner, colleague]) {
      await send(page, "PUT", `companies/${company.id}/workspace-preferences/me`, { coordinatorWorkspaceEnabled: false });
    }
    /** A task in the backlog, so that nothing starts. */
    const task = (title: string, assigneeAgentId: string, assigneeAdapterOverrides?: Settings) =>
      send(owner, "POST", `companies/${company.id}/issues`, { title, status: "backlog", assigneeAgentId, assigneeAdapterOverrides });
    return {
      owner, colleague, mainAgent, worker, task, send, close,
      saved: async (id: string) => (await (await owner.request.get(`${origin}/api/issues/${id}`)).json()) as
        { assigneeAgentId: string; assigneeAdapterOverrides: Settings | null },
      async open(page: Page, issue: { identifier: string; title: string }) {
        await page.goto(`${origin}/${company.issuePrefix}/issues/${issue.identifier}`);
        await expect(page.getByTestId("issue-detail-header").getByRole("heading", { name: issue.title, exact: true })).toBeVisible({ timeout: 45_000 });
        const show = page.getByRole("button", { name: "Show properties", exact: true });
        const assignee = page.locator('[data-property-label="Assignee"]').first();
        await expect(assignee.or(show).first()).toBeVisible();
        if (!await assignee.isVisible()) await show.click();
        await expect(assignee).toBeVisible();
      },
    };
  } catch (error) {
    await close();
    throw error;
  }
}

/** The button that shows a property's value and opens its choices. */
const property = (page: Page, label: string) => page.locator('[data-property-row="true"]')
  .filter({ has: page.locator(`[data-property-label="${label}"]`) }).getByRole("button").first();
const chromeSwitch = (page: Page) => page.getByText("Enable Chrome (--chrome)", { exact: true }).locator("..").getByRole("switch");

// Two people sign in here, so nothing that records requests is kept.
test.use({ trace: "off", video: "off" });
test.setTimeout(180_000);

test("a task moved to its owner's main agent keeps its model, and the open page follows and shows what was taken off", async ({ browser }, info) => {
  const org = await organization(browser);
  const { owner: page, mainAgent, worker } = org;
  try {
    const issue = await org.task("Sort the seed list", worker.id);
    const env = { SAMPLE: { type: "plain", value: "from-the-colleague" } };
    await org.send(org.colleague, "PATCH", `issues/${issue.id}`, { assigneeAdapterOverrides: { adapterConfig: { model: "sample-model", chrome: true, env } } });
    await org.open(page, issue);
    await expect(property(page, "Model")).toHaveText("Override · sample-model · Chrome");

    await property(page, "Assignee").click();
    const search = page.getByPlaceholder("Search assignees...");
    await search.fill(mainAgent.name);
    await search.locator("..").getByRole("button").filter({ hasText: mainAgent.name }).click();
    await expect(property(page, "Assignee")).toContainText(mainAgent.name);
    await expect(property(page, "Model")).toHaveText("Override · sample-model");

    await page.getByRole("tab", { name: "Activity", exact: true }).click();
    await expect(page.getByText("The settings chosen for this task were taken off, because a person's main agent has it now. Please choose them again if you still want them. "
      + `adapterConfig.chrome: true, adapterConfig.env: ${JSON.stringify(env)}`, { exact: true })).toBeVisible();
    await page.screenshot({ path: info.outputPath("activity.png") });
    expect(await org.saved(issue.id)).toMatchObject({ assigneeAgentId: mainAgent.id });
    expect((await org.saved(issue.id)).assigneeAdapterOverrides).toEqual({ adapterConfig: { model: "sample-model" } });

    // The owner adds a choice of their own on the open page.
    await property(page, "Model").click();
    await expect(chromeSwitch(page)).toHaveAttribute("aria-checked", "false");
    await chromeSwitch(page).click();
    await expect(chromeSwitch(page)).toHaveAttribute("aria-checked", "true");
    await expect.poll(async () => (await org.saved(issue.id)).assigneeAdapterOverrides)
      .toEqual({ adapterConfig: { model: "sample-model", chrome: true } });
    await page.screenshot({ path: info.outputPath("own-choice.png") });
  } finally { await org.close(); }
});

test("a colleague's switch on a main agent's task is refused with the reason, and stays off after a reload", async ({ browser }, info) => {
  const org = await organization(browser);
  const { colleague: page, mainAgent } = org;
  try {
    const settings = { adapterConfig: { model: "sample-model" } };
    const issue = await org.task("Plan the herb beds", mainAgent.id, settings);
    await org.open(page, issue);
    await property(page, "Model").click();
    await expect(chromeSwitch(page)).toHaveAttribute("aria-checked", "false");
    await chromeSwitch(page).click();
    await expect(page.getByText("The owner of this main agent chooses these settings of its tasks: adapterConfig.chrome.")).toBeVisible();
    await page.screenshot({ path: info.outputPath("refused.png") });

    await page.reload();
    await org.open(page, issue);
    await expect(property(page, "Model")).toHaveText("Override · sample-model");
    await property(page, "Model").click();
    await expect(chromeSwitch(page)).toHaveAttribute("aria-checked", "false");
    expect((await org.saved(issue.id)).assigneeAdapterOverrides).toEqual(settings);
  } finally { await org.close(); }
});
