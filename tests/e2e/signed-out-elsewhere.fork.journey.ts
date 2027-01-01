import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test, type APIRequestContext, type BrowserContext, type Page, type Request } from "@playwright/test";

// Ours. A session can end while a page is open: it expires, or the person signs out on another device. The sign-in page
// then says so, a message that was being sent is kept for the person who wrote it, and nobody else who signs in on this
// browser ever sees it.
test.use({ screenshot: "off", video: "off", trace: "off" });
test.setTimeout(420_000);

/** The shared test server has no sign-in. Same built pages and launcher, own database, real browser sessions. */
async function authenticatedServer() {
  const socket = createServer().listen(0, "127.0.0.1");
  await once(socket, "listening");
  const address = socket.address();
  socket.close();
  await once(socket, "close");
  if (!address || typeof address === "string") throw new Error("Expected a loopback port");
  const origin = `http://127.0.0.1:${address.port}`;
  const home = await mkdtemp(path.join(tmpdir(), "signed-out-elsewhere-"));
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
  await expect.poll(async () => {
    if (server.exitCode !== null) throw new Error(`Authenticated server exited: ${server.exitCode}`);
    const response = await fetch(`${origin}/api/health`).catch(() => null);
    return response?.ok && (await response.json()).deploymentMode;
  }, { timeout: 120_000 }).toBe("authenticated");
  // The agent runs here; its run logs live under `home`, so the folder is kept, not removed.
  return { origin, config, async stop() { server.kill("SIGTERM"); await exited; } };
}

type Person = { email: string; password: string };
const NOTICE = "You were signed out. Text you hadn't sent wasn't kept.";
const KEPT = "The message you were sending is kept until you sign in again.";

const editor = (page: Page) => page.getByTestId("task-chat-composer-input").last().locator('[contenteditable="true"],textarea').first();
const signInPage = (page: Page) => page.getByRole("heading", { name: "Sign in to Paperclip" });

/** Ends the browser's session on the server, as another device or an expiry does. The page is not told. */
async function endSession(context: BrowserContext, origin: string) {
  const cookie = (await context.cookies()).map(({ name, value }) => `${name}=${value}`).join("; ");
  const response = await fetch(`${origin}/api/auth/sign-out`, {
    method: "POST", headers: { Origin: origin, Cookie: cookie, "Content-Type": "application/json" }, body: "{}",
  });
  expect(response.ok).toBe(true);
}

async function signIn(page: Page, person: Person) {
  await page.getByLabel("Email").fill(person.email);
  await page.getByLabel("Password").fill(person.password);
  // The server takes three sign-ins in ten seconds; a person who is told to try again does.
  await expect(async () => {
    await page.getByRole("button", { name: "Sign In" }).click({ timeout: 1_000 });
    await expect(page).not.toHaveURL(/\/auth/, { timeout: 4_000 });
  }).toPass({ timeout: 45_000 });
}

/** Where this browser still holds the text: storage area and key. */
const stored = (page: Page, text: string) => page.evaluate(needle => [["local", localStorage], ["session", sessionStorage]].flatMap(([name, area]) =>
  Object.entries(area as Storage).filter(([, value]) => String(value).includes(needle)).map(([key]) => `${name} ${key}`)), text);

for (const [form, viewport] of [["desktop", { width: 1440, height: 900 }], ["phone", { width: 390, height: 844 }]] as const) {
  test(`a page that is signed out from elsewhere says so and keeps the message being sent (${form})`, async ({ browser }, testInfo) => {
    const { origin, config, stop } = await authenticatedServer();
    const context = await browser.newContext({ viewport, serviceWorkers: "block" });
    const page = await context.newPage();
    const shot = (name: string) => page.screenshot({ path: testInfo.outputPath(`${form}-${name}.png`) });
    const post = async (request: APIRequestContext, route: string, data: object) => {
      const response = await request.post(`${origin}/api/${route}`, { headers: { Origin: origin }, data });
      expect(response.ok(), `POST ${route.split("/")[0]}: ${response.status()}`).toBe(true);
      return response.json();
    };
    const log = (scenario: string, facts: object) => console.log("signed-out-elsewhere", JSON.stringify({ form, scenario, ...facts }));
    try {
      const writer: Person = { email: `${randomUUID()}@example.invalid`, password: randomUUID() };
      const other: Person = { email: `${randomUUID()}@example.invalid`, password: randomUUID() };
      await post(page.request, "auth/sign-up/email", { name: "Example writer", ...writer });
      const invite = execFileSync(process.platform === "win32" ? "pnpm.cmd" : "pnpm", [
        "--filter", "@paperclipai/db", "exec", "tsx", path.resolve("packages/db/scripts/create-auth-bootstrap-invite.ts"),
        "--config", config, "--base-url", origin,
      ], { encoding: "utf8" }).trim();
      await post(page.request, `invites/${new URL(invite, origin).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
      const company = await post(page.request, "companies", { name: "Example company" });
      const agent = await post(page.request, `companies/${company.id}/agents`, {
        name: "Example agent", adapterType: "process",
        adapterConfig: { command: process.execPath, args: [path.resolve("tests/e2e/fixtures/agent-chat.mjs")], graceSec: 1 },
        runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
      });
      const task = await post(page.request, `companies/${company.id}/issues`, { title: "Example task", status: "backlog" });
      const chat = await post(page.request, `companies/${company.id}/chats/${agent.id}`, {});
      // The other person belongs to the same company: what they may open is not what protects the text.
      const join = await post(page.request, `companies/${company.id}/invites`, { allowedJoinTypes: "human", humanRole: "operator" });
      const otherContext = await browser.newContext();
      await post(otherContext.request, "auth/sign-up/email", { name: "Another person", ...other });
      await post(otherContext.request, `invites/${new URL(join.inviteUrl, origin).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
      await otherContext.close();

      const taskPage = `${origin}/${company.issuePrefix}/issues/${task.identifier}`;
      const chatPage = `${origin}/${company.issuePrefix}/chats/${agent.id}`;
      const open = async (address: string) => {
        await page.goto(address);
        await expect(editor(page)).toBeVisible({ timeout: 45_000 });
      };
      const copies = async (issueId: string, body: string) => {
        const listed = await (await page.request.get(`${origin}/api/issues/${issueId}/comments?order=asc`)).json();
        return (Array.isArray(listed) ? listed : listed.comments ?? []).filter((comment: { body: string }) => comment.body === body).length;
      };

      // 1. Text that was only typed. The page finds out by itself and says what happened.
      const typed = `Only typed ${randomUUID()}`;
      await open(taskPage);
      await editor(page).fill(typed);
      await expect.poll(async () => (await stored(page, typed)).length, { timeout: 10_000 }).toBeGreaterThan(0);
      await endSession(context, origin);
      const ended = Date.now();
      await page.reload();
      await expect(signInPage(page)).toBeVisible({ timeout: 60_000 });
      await shot("1-typed");
      log("typed", { ms: Date.now() - ended, text: (await page.locator("form").locator("..").innerText()).slice(0, 300), stored: await stored(page, typed) });
      await expect.soft(page.getByText(NOTICE, { exact: true })).toBeVisible({ timeout: 2_000 });
      await expect.soft(page.getByText(KEPT, { exact: true })).toHaveCount(0);
      expect.soft(await stored(page, typed), "text that wasn't sent is gone").toEqual([]);
      await signIn(page, writer);

      // 2. A message that is sent after the session ended, on a task and in a chat.
      for (const [place, address, issueId] of [["task", taskPage, task.id], ["chat", chatPage, chat.id]] as const) {
        const sent = `Sent from the ${place} ${randomUUID()}`;
        await open(address);
        await editor(page).fill(sent);
        // The page still looks signed in until its next look at the session: hold that look, to see what the send itself says.
        let release = () => {};
        const held = new Promise<void>(resolve => { release = resolve; });
        await page.route("**/api/auth/get-session*", async route => { await held; await route.continue(); });
        // The session ends just before the message arrives.
        const isSend = (request: Request) => ["POST", "PATCH"].includes(request.method()) && (request.postData() ?? "").includes(sent);
        let ended: Promise<void> | null = null;
        await page.route("**/api/issues/**", async route => {
          if (isSend(route.request())) await (ended ??= endSession(context, origin));
          await route.continue();
        });
        const answer = page.waitForResponse(response => isSend(response.request()), { timeout: 20_000 });
        await page.getByTestId("task-chat-composer-send").last().click();
        const refusal = await answer;
        await page.waitForTimeout(700);
        await shot(`2-${place}-sent`);
        const said = await page.locator("body").innerText();
        log(`${place} sent`, { status: refusal.status(), body: await refusal.text().catch(() => null), notFound: /not found|doesn’t exist/i.test(said), signedOut: /You're signed out/.test(said) });
        expect.soft(said, `${place}: not "Issue not found"`).not.toMatch(/Issue not found|doesn’t exist/);
        expect.soft(said, `${place}: says what happened`).toContain("You're signed out");
        release();
        await expect.soft(signInPage(page), `${place}: the page asks for the sign-in by itself`).toBeVisible({ timeout: 15_000 });
        await page.unroute("**/api/auth/get-session*");
        await page.unroute("**/api/issues/**");
        if (!await signInPage(page).isVisible()) await page.reload();
        await expect(signInPage(page)).toBeVisible({ timeout: 60_000 });
        await shot(`3-${place}-sign-in`);
        await expect.soft(page.getByText(NOTICE, { exact: true })).toBeVisible({ timeout: 2_000 });
        await expect.soft(page.getByText(KEPT, { exact: true })).toBeVisible({ timeout: 2_000 });
        expect.soft(await page.locator("body").innerText(), `${place}: the sign-in page shows none of the text`).not.toContain(sent);

        // Somebody else signs in on this browser and opens the same page.
        await signIn(page, other);
        await open(address);
        await page.waitForTimeout(4_000); // Longer than the first automatic resend.
        const seen = await page.evaluate(() => document.body.innerText + [...document.querySelectorAll("input,textarea")].map(field => (field as HTMLInputElement).value).join(" "));
        await shot(`4-${place}-other-person`);
        expect(seen, `${place}: another person never sees the text`).not.toContain(sent);
        log(`${place} other person`, { shown: seen.includes(sent), stored: await stored(page, sent) });
        await endSession(context, origin);
        await page.goto(address);
        await expect(signInPage(page)).toBeVisible({ timeout: 60_000 });

        // The writer comes back: the message goes out, once, as theirs.
        await signIn(page, writer);
        await open(address);
        await expect.soft.poll(() => copies(issueId, sent), { timeout: 30_000, message: `${place}: the message is sent after signing in again` }).toBe(1);
        await page.waitForTimeout(3_000);
        await shot(`5-${place}-back`);
        log(`${place} back`, { copies: await copies(issueId, sent), stored: await stored(page, sent) });
        expect.soft(await copies(issueId, sent), `${place}: only once`).toBe(1);
      }

      // 3. A person who signs out on purpose is told nothing.
      await open(taskPage);
      if (form === "desktop") {
        await page.getByRole("button", { name: "Open account menu" }).click();
        await page.getByRole("button", { name: "Sign out" }).or(page.getByRole("menuitem", { name: "Sign out" })).first().click();
        await expect(signInPage(page)).toBeVisible({ timeout: 30_000 });
        await expect.soft(page.getByText("You were signed out.")).toHaveCount(0);
        await shot("6-own-sign-out");
      }
    } finally {
      await context.close();
      await stop();
    }
  });
}
