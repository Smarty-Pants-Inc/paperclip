import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { chmod, mkdtemp, readdir, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test as base, type Page } from "@playwright/test";
import { send } from "./agent-chat.shared";

const loader = path.resolve("cli/node_modules/tsx/dist/loader.mjs");

// The shared local board can't prove what a second signed-in person can do.
const test = base.extend<{ account: Awaited<ReturnType<typeof setup>> }>({
  account: async ({ page }, use) => {
    const socket = createServer().listen(0, "127.0.0.1");
    await once(socket, "listening");
    const address = socket.address();
    socket.close();
    await once(socket, "close");
    if (!address || typeof address === "string") throw new Error("Expected a loopback port");
    const origin = `http://127.0.0.1:${address.port}`;
    const home = await mkdtemp(path.join(tmpdir(), "ai-account-"));
    const config = path.join(home, "config.json");
    const server = spawn(process.execPath, ["--import", loader, "--import", path.resolve("tests/e2e/fixtures/ai-connection-provider.mjs"),
      "tests/e2e/start-e2e-server.ts"], {
      stdio: "ignore",
      env: {
        ...process.env, NODE_ENV: "test", PORT: String(address.port), PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: config,
        PAPERCLIP_API_URL: origin, PAPERCLIP_BIND: "loopback", PAPERCLIP_DEPLOYMENT_MODE: "authenticated",
        PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", PAPERCLIP_E2E_BUILD_UI: "0", PAPERCLIP_OPEN_ON_LISTEN: "false",
        PAPERCLIP_UI_DEV_MIDDLEWARE: "false", BETTER_AUTH_SECRET: randomUUID(), HEARTBEAT_SCHEDULER_INTERVAL_MS: "2000",
      },
    });
    const exited = once(server, "exit");
    try {
      await expect.poll(async () => {
        if (server.exitCode !== null) throw new Error(`Authenticated server exited: ${server.exitCode}`);
        const response = await fetch(origin + "/api/health").catch(() => null);
        return response?.ok && (await response.json()).deploymentMode;
      }, { timeout: 90_000 }).toBe("authenticated");
      await use(await setup(page, origin, config));
    } finally {
      server.kill("SIGTERM");
      await exited;
      // Installed skills have read-only directories; only change the temporary
      // directories, never follow links or chmod shared file inodes.
      for (const entry of await readdir(home, { recursive: true, withFileTypes: true })) {
        if (entry.isDirectory()) await chmod(path.join(entry.parentPath, entry.name), 0o700);
      }
      await rm(home, { recursive: true, force: true });
    }
  },
});

async function setup(owner: Page, origin: string, config: string) {
  const headers = { Origin: origin };
  async function post(route: string, data: object, who = owner) {
    const response = await who.request.post(`${origin}/api/${route}`, { headers, data });
    expect(response.ok(), `POST ${route.split("/")[0]}: ${response.status()}`).toBe(true);
    return response.json();
  }
  const join = async (who: Page, name: string, invite: string) => {
    const { user } = await post("auth/sign-up/email", { name, email: `${randomUUID()}@example.invalid`, password: randomUUID() }, who);
    const token = new URL(invite, origin).pathname.split("/").at(-1);
    await post(`invites/${token}/accept`, { requestType: "human" }, who);
    return user.id;
  };
  const bootstrap = execFileSync(process.platform === "win32" ? "pnpm.cmd" : "pnpm", ["--filter", "@paperclipai/db", "exec", "tsx",
    path.resolve("packages/db/scripts/create-auth-bootstrap-invite.ts"), "--config", config, "--base-url", origin],
  { encoding: "utf8" }).trim();
  const ownerId = await join(owner, "Ari Owner", bootstrap);
  const company = await post("companies", { name: "Accounts" });
  const scope = `companies/${company.id}`;
  const root = `${origin}/${company.issuePrefix}`;
  const assigned = await owner.request.patch(`${origin}/api/${scope}`, {
    headers, data: { defaultDecisionOwnerUserId: ownerId },
  });
  expect(assigned.ok()).toBe(true);
  const { connectionId, grantId } = await post(`${scope}/ai-connections`, {
    provider: "anthropic", method: "api_key", ownership: "shared", name: "Team plan",
    apiKey: "paperclip-e2e-personal-claude-key", agentIds: [], allAgents: true,
  });
  const agent = async (name: string, extraArgs: string[] = []) => post(`${scope}/agents`, {
    name, role: "engineer", adapterType: "claude_local", runner: "legacy",
    adapterConfig: { engine: "cli", extraArgs, command: path.resolve("tests/e2e/fixtures/ai-account-answer.mjs") },
    runtimeConfig: {
      heartbeat: { enabled: false, wakeOnDemand: true },
      aiConnection: { mode: "shared", provider: "anthropic", method: "api_key", connectionId, grantId },
    },
  });
  const writer = await agent("Writer");
  const task = async (title: string) => {
    const issue = await post(`${scope}/issues`, { title, status: "todo", assigneeAgentId: writer.id });
    return `${root}/issues/${issue.identifier}`;
  };
  const ask = async (extraArgs?: string[]) => {
    const chat = await owner.context().newPage();
    const analyst = await agent("Analyst", extraArgs);
    await chat.goto(`${root}/chats/${analyst.id}`);
    await send(chat, "What is the total?");
    return chat;
  };
  return { origin, root, config, headers, post, join, scope, company, connectionId, grantId, writer, ask, task };
}

test.setTimeout(180_000);
test.use({ screenshot: "off", trace: "off", video: "off" });

for (const width of [1280, 390]) {
  test.describe(`${width}px`, () => {
    const viewport = { width, height: 850 };
    test.use({ viewport, isMobile: width === 390, hasTouch: width === 390 });

    test("only a manager can hold work; lifting resumes the task and chat", async ({ browser, page, account }) => {
      const { root, origin, connectionId, scope, post, join, headers } = account;
      const settings = `${root}/apps/${connectionId}`;
      await page.goto(settings);
      const hold = page.getByRole("button", { name: "Hold work", exact: true });
      await expect(hold).toBeVisible();
      await hold.click();
      await expect(page.getByText(/Set by Ari Owner on/)).toBeVisible();

      const member = await browser.newPage({ viewport, isMobile: width === 390, hasTouch: width === 390 });
      try {
        const invite = await post(`${scope}/invites`, { allowedJoinTypes: "human", humanRole: "viewer" });
        await join(member, "Casey Member", invite.inviteUrl);
        await member.goto(settings);
        await expect(member.getByRole("heading", { name: "Team plan" })).toBeVisible();
        await expect(member.getByRole("region", { name: "Connected account" })).toBeVisible();
        await expect(member.getByRole("button", { name: /Hold work|Lift hold/ })).toHaveCount(0);
        await expect(member.getByText(/on hold|Set by Ari Owner/i)).toHaveCount(0);
        const accounts = `${origin}/api/${scope}/ai-connections`;
        const list = await member.request.get(accounts);
        expect(list.ok()).toBe(true);
        const visible = (await list.json()).connections.find((row: { id: string }) => row.id === connectionId);
        expect(visible).toBeDefined();
        expect(visible).not.toHaveProperty("workHold");
        for (const onHold of [false, true]) {
          const direct = await member.request.patch(`${accounts}/${connectionId}/settings`, { headers, data: { onHold } });
          expect(direct.status()).toBe(403);
        }
      } finally {
        await member.close();
      }

      const task = await page.context().newPage();
      await task.goto(await account.task("Prepare the report"));
      const waiting = /New work on this AI account is on hold, set by Ari Owner/;
      await expect(task.getByText(waiting)).toBeVisible({ timeout: 20_000 });
      const chat = await account.ask();
      await expect(chat.getByText(waiting)).toBeVisible({ timeout: 20_000 });
      for (const tab of [task, chat]) {
        await expect(tab.getByRole("button", { name: "Try now" })).toHaveCount(0);
        await expect(tab.getByText(/The total is forty|The report is ready/)).toHaveCount(0);
      }

      await page.getByRole("button", { name: "Lift hold" }).click();
      await expect(hold).toBeVisible();
      await expect(chat.getByText("The total is forty.", { exact: true })).toBeVisible({ timeout: 30_000 });
      await expect(task.getByText("The report is ready.", { exact: true })).toBeVisible({ timeout: 30_000 });
      for (const tab of [task, chat]) await expect(tab.getByText(waiting)).toHaveCount(0);
    });

    test("one Inbox notice for a waiting task and chat clears on the first answer", async ({ browser, page, account }) => {
      const { root, config, company, connectionId, grantId, writer } = account;
      const inbox = `${root}/decisions`;
      await page.goto(inbox);
      const empty = page.getByText(/You['’]re caught up/);
      await expect(empty).toBeVisible();
      execFileSync(process.execPath, ["--import", loader, "tests/e2e/fixtures/ai-account-history.ts",
        config, company.id, writer.id, connectionId, grantId]);
      const reason = /The AI account refuses every call/;
      const task = await page.context().newPage();
      await task.goto(await account.task("Prepare the report"));
      await expect(task.getByText(reason)).toBeVisible({ timeout: 20_000 });
      // A new human message normally tries the account immediately. Queue it
      // under a manual hold; lifting that hold must not clear the refusal.
      const settings = await page.context().newPage();
      await settings.goto(`${root}/apps/${connectionId}`);
      const hold = settings.getByRole("button", { name: "Hold work" });
      await hold.click();
      const lift = settings.getByRole("button", { name: "Lift hold" });
      await expect(lift).toBeVisible();
      const gate = path.join(path.dirname(config), "allow-chat-answer");
      const chat = await account.ask(["--answer-after", gate]);
      await expect(chat.getByText(/on hold, set by Ari Owner/)).toBeVisible({ timeout: 20_000 });
      await lift.click();
      await expect(hold).toBeVisible();
      await chat.reload();
      await expect(chat.getByText(reason)).toBeVisible();
      await task.reload();
      await expect(task.getByText(reason)).toBeVisible();
      await page.reload();
      const notice = page.getByText("The AI account “Team plan” refuses every call", { exact: true });
      await expect(notice).toBeVisible();
      await expect(page.locator("[data-attention-card]")).toHaveCount(1);
      await expect(page.getByText(/Tasks and chats waiting: 2\./)).toBeVisible();

      // The same retry appears in Classic's Activity tab, not as a usage limit.
      const workspace = (coordinatorWorkspaceEnabled: boolean) => page.request.put(
        `${account.origin}/api/${account.scope}/workspace-preferences/me`,
        { headers: account.headers, data: { coordinatorWorkspaceEnabled } },
      );
      const experimental = await page.request.patch(`${account.origin}/api/instance/settings/experimental`, {
        headers: account.headers, data: { enableClassicTaskInterface: true },
      });
      expect(experimental.ok()).toBe(true);
      expect((await workspace(false)).ok()).toBe(true);
      const classic = await browser.newPage({ viewport, isMobile: width === 390, hasTouch: width === 390 });
      await classic.context().addCookies(await page.context().cookies());
      await classic.goto(task.url());
      const activity = classic.getByRole("tab", { name: /Activity/i }).first();
      await expect(activity).toBeVisible();
      await activity.click();
      await expect(classic.getByText("Tries this task now", { exact: true })).toBeVisible();
      await expect(classic.getByText(/Waiting for provider usage to reset|Provider usage limit/)).toHaveCount(0);
      await expect(classic.getByText("Waiting for the AI account", { exact: true }).first()).toBeVisible();
      await classic.close();
      expect((await workspace(true)).ok()).toBe(true);

      // Keep the second answer back so the first alone has to clear the notice.
      try {
        await task.getByRole("button", { name: "Try now" }).click();
        await expect(task.getByText("The report is ready.", { exact: true })).toBeVisible({ timeout: 30_000 });
        await expect(task.getByText(reason)).toHaveCount(0);
        await page.reload();
        await expect(empty).toBeVisible();
        await expect(notice).toHaveCount(0);
        await expect(chat.getByText("The total is forty.", { exact: true })).toHaveCount(0);
      } finally {
        await writeFile(gate, "");
      }
      await expect(chat.getByText("The total is forty.", { exact: true })).toBeVisible({ timeout: 30_000 });
      await expect(chat.getByText(reason)).toHaveCount(0);
    });
  });
}
