import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test, type APIRequestContext, type Browser, type Page } from "@playwright/test";

test.setTimeout(240_000);

/** A signed-in server of its own that trusts a front server on this machine, so each browser can come from its own address. */
async function authenticatedServer() {
  const socket = createServer().listen(0, "127.0.0.1");
  await once(socket, "listening");
  const address = socket.address();
  socket.close();
  await once(socket, "close");
  if (!address || typeof address === "string") throw new Error("Expected a loopback port");
  const origin = `http://127.0.0.1:${address.port}`;
  const home = await mkdtemp(path.join(tmpdir(), "sign-in-notice-"));
  const config = path.join(home, "config.json");
  const server = spawn(process.execPath, ["--import", path.resolve("cli/node_modules/tsx/dist/loader.mjs"), "tests/e2e/start-e2e-server.ts"], {
    stdio: "ignore",
    env: {
      ...process.env, NODE_ENV: "test", PORT: String(address.port), PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: config,
      PAPERCLIP_API_URL: origin, PAPERCLIP_BIND: "loopback", PAPERCLIP_DEPLOYMENT_MODE: "authenticated",
      PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", PAPERCLIP_E2E_BUILD_UI: "0", PAPERCLIP_OPEN_ON_LISTEN: "false",
      PAPERCLIP_UI_DEV_MIDDLEWARE: "false", BETTER_AUTH_SECRET: randomUUID(), TRUST_PROXY: "loopback,uniquelocal", PAPERCLIP_AUTH_RATE_LIMIT_ENABLED: "false",
    },
  });
  const exited = once(server, "exit");
  return { origin, config, async stop() {
    server.kill("SIGTERM");
    await Promise.race([exited, new Promise<void>(resolve => setTimeout(resolve, 5000))]);
    if (server.exitCode === null) server.kill("SIGKILL");
    await exited;
  } };
}

test("a sign-in from a new place shows in the Inbox of the person and of the owner, on computer and phone, and only there", async ({ browser }, info) => {
  const { origin, config, stop } = await authenticatedServer();
  const from = async (address: string, size = { width: 1280, height: 900 }) => {
    const context = await (browser as Browser).newContext({ viewport: size, serviceWorkers: "block", extraHTTPHeaders: { "x-forwarded-for": address } });
    return context.newPage();
  };
  const post = async (request: APIRequestContext, route: string, data: object) => {
    const response = await request.post(`${origin}/api/${route}`, { headers: { Origin: origin }, data });
    expect(response.ok(), `POST ${route.split("/")[0]}: ${response.status()}`).toBe(true);
    return response.json();
  };
  const accept = (request: APIRequestContext, url: string) => post(request, `invites/${new URL(url, origin).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
  const signUp = async (page: Page, name: string) => {
    const account = { name, email: `${randomUUID()}@example.invalid`, password: randomUUID() };
    await post(page.request, "auth/sign-up/email", account);
    return account;
  };
  try {
    await expect.poll(() => fetch(`${origin}/api/health`).then(response => response.ok, () => false), { timeout: 120_000 }).toBe(true);
    const owner = await from("198.51.100.1");
    await signUp(owner, "Olga Owner");
    await accept(owner.request, execFileSync("pnpm", ["--filter", "@paperclipai/db", "exec", "tsx", path.resolve("packages/db/scripts/create-auth-bootstrap-invite.ts"),
      "--config", config, "--base-url", origin], { encoding: "utf8" }).trim());
    const company = await post(owner.request, "companies", { name: "Sign-in notices" });
    const join = async (page: Page, name: string) => {
      const account = await signUp(page, name);
      const invite = await post(owner.request, `companies/${company.id}/invites`, { allowedJoinTypes: "human", humanRole: "operator" });
      const request = await accept(page.request, invite.inviteUrl ?? invite.url ?? `/invite/${invite.token}`);
      if (request.status === "pending_approval") await post(owner.request, `companies/${company.id}/join-requests/${request.id}/approve`, {});
      return account;
    };
    const laptop = await from("203.0.113.10");
    const ada = await join(laptop, "Ada Example");
    const colleague = await from("203.0.113.30");
    await join(colleague, "Max Colleague");
    const inbox = async (page: Page) => {
      const feed = page.waitForResponse(response => response.url().includes(`/companies/${company.id}/attention?`) && response.ok());
      await page.goto(`${origin}/${company.issuePrefix}/decisions`);
      await feed;
    };
    const own = (page: Page) => page.getByText("Was this you? New sign-in to your account").first();
    const others = (page: Page) => page.getByText("New sign-in to Ada Example's account").first();

    // Nobody has a notice from joining.
    await inbox(laptop);
    await expect(laptop.getByRole("main")).toBeVisible({ timeout: 45_000 });
    await expect(own(laptop)).toHaveCount(0);

    // A stranger with Ada's password, somewhere else, in a browser of their own.
    const signIn = async (page: Page) => {
      await page.goto(`${origin}/auth`);
      await page.getByLabel(/email/i).fill(ada.email);
      await page.getByLabel(/password/i).first().fill(ada.password);
      await page.getByRole("button", { name: /^sign in$/i }).last().click();
      await expect(page).not.toHaveURL(/\/auth/, { timeout: 45_000 });
    };
    const stranger = await from("192.0.2.77");
    await signIn(stranger);

    for (const [page, notice, name] of [[laptop, own, "person"], [owner, others, "owner"]] as const) {
      await inbox(page);
      await expect(notice(page)).toBeVisible({ timeout: 45_000 });
      await expect(page.getByText(/From 192\.0\.2\.77, with Chrome on \w+/).first()).toBeVisible();
      await expect(page.getByText("Sign out of my other devices").first()).toBeVisible();
      await page.screenshot({ path: info.outputPath(`${name}.png`) });
      await page.setViewportSize({ width: 393, height: 852 });
      await expect(notice(page)).toBeVisible();
      await page.screenshot({ path: info.outputPath(`${name}-phone.png`) });
      await page.setViewportSize({ width: 1280, height: 900 });
    }
    await inbox(colleague);
    await expect(others(colleague)).toHaveCount(0);
    await colleague.context().close();

    // The stranger clears Ada's. The owner still has it.
    await inbox(stranger);
    await expect(own(stranger)).toBeVisible({ timeout: 45_000 });
    const card = stranger.locator("[data-attention-card]").filter({ hasText: "Was this you?" });
    await card.getByRole("button", { name: /close|dismiss|more|actions/i }).first().click();
    await stranger.getByRole("menuitem", { name: /archive/i }).first().click();
    await expect(card).toHaveCount(0, { timeout: 15_000 });
    await inbox(owner);
    await expect(others(owner)).toBeVisible({ timeout: 45_000 });
    await owner.context().close();

    // Without a visitor address, two separate browser profiles of one kind share a card.
    const phone = await from("127.0.0.1", { width: 393, height: 852 });
    await signIn(phone);
    await inbox(phone);
    const blind = (page: Page) => page.locator("[data-attention-card]").filter({ hasText: "can't see the address" });
    await blind(phone).getByRole("button", { name: /close|dismiss|more|actions/i }).first().click();
    await phone.getByRole("menuitem", { name: /archive/i }).first().click();
    await expect(blind(phone)).toHaveCount(0, { timeout: 15_000 });
    const another = await from("127.0.0.1");
    await signIn(another);
    await another.context().close();
    for (const [page, name] of [[laptop, "desktop"], [phone, "phone"]] as const) {
      await inbox(page);
      await expect(blind(page)).toHaveCount(1);
      await expect(blind(page)).toContainText("2 sign-ins");
      await page.screenshot({ path: info.outputPath(`returned-${name}.png`) });
    }

    // Ada still gets to where the notice sends her, and the stranger is out.
    await laptop.goto(`${origin}/${company.issuePrefix}/company/settings/instance/profile`);
    const form = laptop.getByTestId("change-password-form");
    const changed = randomUUID();
    await form.getByLabel("Current password").fill(ada.password);
    await form.getByLabel("New password", { exact: true }).fill(changed);
    await form.getByLabel("Confirm new password").fill(changed);
    await form.getByLabel("Sign out of my other devices").click();
    await form.getByRole("button", { name: /change password/i }).click();
    await expect(form.getByText("Password changed.")).toBeVisible();
    expect((await stranger.request.get(`${origin}/api/auth/get-session`)).status()).toBe(401);
  } finally {
    await stop();
  }
});
