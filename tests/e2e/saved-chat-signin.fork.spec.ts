import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test, type APIRequestContext, type Page } from "@playwright/test";

// The shared local_trusted server cannot exercise cookie expiry. Use the same
// built UI and server launcher, but a private database and real browser sessions.
async function authenticatedServer() {
  const socket = createServer().listen(0, "127.0.0.1");
  await once(socket, "listening");
  const address = socket.address();
  socket.close();
  await once(socket, "close");
  if (!address || typeof address === "string") throw new Error("Expected a loopback port");
  const origin = `http://127.0.0.1:${address.port}`;
  const home = await mkdtemp(path.join(tmpdir(), "saved-chat-"));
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
    await exited;
    await rm(home, { recursive: true, force: true });
  } };
}

function gate() {
  let open!: () => void;
  const pending = new Promise<void>(resolve => { open = resolve; });
  return { open, pending };
}

test.setTimeout(180_000);
test.use({ screenshot: "off", video: "off", trace: "off" });

test("saved chat stays concealed past the history deadline until the browser session is verified", async ({ browser, page }) => {
  const { origin, config, server, stop } = await authenticatedServer();
  const headers = { Origin: origin };
  const member = await browser.newContext({ serviceWorkers: "block" });
  async function post(request: APIRequestContext, route: string, data: object) {
    const response = await request.post(`${origin}/api/${route}`, { headers, data });
    expect(response.ok(), `POST ${route.split("/")[0]}: ${response.status()}`).toBe(true);
    return response.json();
  }
  async function signUp(request: APIRequestContext, name: string) {
    const email = `${randomUUID()}@example.invalid`;
    await post(request, "auth/sign-up/email", { name, email, password: randomUUID() });
    return email;
  }
  try {
    await expect.poll(async () => {
      if (server.exitCode !== null) throw new Error(`Authenticated server exited: ${server.exitCode}`);
      const response = await fetch(`${origin}/api/health`).catch(() => null);
      return response?.ok && (await response.json()).deploymentMode;
    }, { timeout: 90_000 }).toBe("authenticated");
    await signUp(page.request, "Company owner");
    const invite = execFileSync(process.platform === "win32" ? "pnpm.cmd" : "pnpm", [
      "--filter", "@paperclipai/db", "exec", "tsx", path.resolve("packages/db/scripts/create-auth-bootstrap-invite.ts"),
      "--config", config, "--base-url", origin,
    ], { encoding: "utf8" }).trim();
    const accept = (request: APIRequestContext, url: string) =>
      post(request, `invites/${new URL(url, origin).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
    await accept(page.request, invite);
    const company = await post(page.request, "companies", { name: "Saved chat" });
    const scope = `companies/${company.id}`;
    const createAgent = (name: string) => post(page.request, `${scope}/agents`, {
      name, adapterType: "process", adapterConfig: { command: "true" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
    });
    await createAgent("Owner primary"); // The first agent is private to its creator.
    const agent = await createAgent("Shared agent");
    const join = await post(page.request, `${scope}/invites`, { allowedJoinTypes: "human", humanRole: "operator" });
    const email = await signUp(member.request, "Chat member");
    await accept(member.request, join.inviteUrl);
    const { members } = await (await page.request.get(`${origin}/api/${scope}/members`)).json();
    const membership = members.find((row: { user?: { email: string } }) => row.user?.email === email);
    const chat = await post(member.request, `${scope}/chats/${agent.id}`, {});
    const text = `Saved message ${randomUUID()}`;
    await post(member.request, `issues/${chat.id}/comments`, { body: text, clientRequestId: randomUUID() });
    const url = `${origin}/${company.issuePrefix}/chats/${agent.id}`;
    const bootstrap = `/api/companies/by-prefix/${company.issuePrefix}/chats/${agent.id}/bootstrap`;
    const saved = (tab: Page) => tab.evaluate(body => Object.keys(localStorage).some(key =>
      key.startsWith("paperclip:query-cache:v1:") && localStorage.getItem(key)?.includes(body)), text);
    const first = await member.newPage();
    await first.goto(url);
    await expect(first.getByText(text, { exact: true }).first()).toBeVisible();
    await first.goto(`${origin}/favicon.svg`); // pagehide flushes the cache; no app runs here.
    await expect.poll(() => saved(first)).toBe(true);
    const storageState = await member.storageState();

    // Observe the same real 15 s deadline concurrently in four separate browsers.
    // Suspend the member only after the signed-in control has finished its read.
    const confirmed = gate();
    await Promise.all(["confirmed", "expired", "other member", "suspended"].map(scenario => test.step(scenario, async () => {
      const context = await browser.newContext({ storageState, serviceWorkers: "block" });
      const tab = await context.newPage();
      const message = tab.getByText(text, { exact: true }).first();
      const prefix = gate(), rest = gate();
      try {
        if (scenario === "expired" || scenario === "other member") await context.clearCookies();
        if (scenario === "other member") await context.addCookies(await page.context().cookies());
        await tab.route("**/api/**", async route => {
          const pathname = new URL(route.request().url()).pathname;
          if (pathname === bootstrap) await prefix.pending;
          else if (pathname !== "/api/health" && !(scenario === "confirmed" && pathname === "/api/auth/get-session")) await rest.pending;
          await route.continue();
        });
        await tab.goto(url, { waitUntil: "domcontentloaded" });
        const loading = tab.getByTestId("task-chat-history-loading");
        await expect(loading).toBeVisible();
        if (scenario === "confirmed") {
          await expect(message).toBeVisible({ timeout: 20_000 });
          await expect(tab.getByText("Some task history is still loading.")).toBeVisible();
        } else {
          const exposed = await message.waitFor({ state: "visible", timeout: 16_000 }).then(() => true, error => {
            if (error.name !== "TimeoutError") throw error;
            return false;
          });
          expect.soft(exposed, scenario).toBe(false);
          expect.soft(await loading.isVisible(), scenario).toBe(true);
        }
        if (scenario === "suspended") {
          await confirmed.pending;
          const response = await page.request.patch(`${origin}/api/${scope}/members/${membership.id}`, { headers, data: { status: "suspended" } });
          expect(response.ok()).toBe(true);
        }
        // Only the prefix read may run: no later read can mask a stale record.
        const answer = tab.waitForResponse(response => new URL(response.url()).pathname === bootstrap);
        prefix.open();
        const response = await answer;
        expect(response.status()).toBe(scenario === "expired" ? 401 : scenario === "suspended" ? 404 : 200);
        if (scenario === "other member") expect((await response.json()).chat).toBeNull();
        if (scenario !== "confirmed") {
          await expect.configure({ soft: true }).poll(() => saved(tab), { timeout: 5_000, message: scenario }).toBe(false);
          await expect.soft(message, scenario).not.toBeVisible({ timeout: 5_000 });
        }
        rest.open();
        if (scenario === "expired") await expect(tab.getByRole("heading", { name: "Sign in to Paperclip" })).toBeVisible();
      } finally {
        if (scenario === "confirmed") confirmed.open();
        prefix.open();
        rest.open();
        await context.close();
      }
    })));
  } finally {
    await member.close();
    await stop();
  }
});
