import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp } from "node:fs/promises";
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
  const home = await mkdtemp(path.join(tmpdir(), "saved-task-"));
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
    await exited; // The server's folder, with its logs, is kept.
  } };
}

function gate() {
  let open!: () => void;
  const pending = new Promise<void>(resolve => { open = resolve; });
  return { open, pending };
}

const sessionPath = "/api/auth/get-session";
const composer = (tab: Page) => tab.getByTestId("task-chat-composer-input").last().locator('[contenteditable="true"],textarea').first();

test.setTimeout(150_000);
test.use({ screenshot: "off", video: "off", trace: "off" });

// The task's text is on its own page behind the title card: open it, read it, go back.
async function expectTaskText(page: Page, terms: { subject: string; description: string }) {
  await page.getByTestId("issue-detail-header").getByRole("heading", { name: terms.subject, exact: true }).click();
  await expect(page.getByRole("dialog").getByText(terms.description)).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(page.getByRole("dialog")).toHaveCount(0);
}

test("saved task stays concealed before its browser session is verified", async ({ browser, page }) => {
  const { origin, config, server, stop } = await authenticatedServer();
  const headers = { Origin: origin };
  try {
    await expect.poll(async () => {
      if (server.exitCode !== null) throw new Error(`Authenticated server exited: ${server.exitCode}`);
      const response = await fetch(`${origin}/api/health`).catch(() => null);
      return response?.ok && (await response.json()).deploymentMode;
    }, { timeout: 90_000 }).toBe("authenticated");

    async function post(request: APIRequestContext, route: string, data: object) {
      const response = await request.post(`${origin}/api/${route}`, { headers, data });
      expect(response.ok(), `POST ${route.split("/")[0]}: ${response.status()}`).toBe(true);
      return response.json();
    }
    const password = randomUUID();
    const email = `${randomUUID()}@example.invalid`;
    await post(page.request, "auth/sign-up/email", { name: "Company owner", email, password });
    const invite = execFileSync(process.platform === "win32" ? "pnpm.cmd" : "pnpm", [
      "--filter", "@paperclipai/db", "exec", "tsx", path.resolve("packages/db/scripts/create-auth-bootstrap-invite.ts"),
      "--config", config, "--base-url", origin,
    ], { encoding: "utf8" }).trim();
    await post(page.request, `invites/${new URL(invite, origin).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
    const company = await post(page.request, "companies", { name: "Saved task" });
    const terms = {
      subject: `Saved subject ${randomUUID()}`, description: `Saved description ${randomUUID()}`,
      comment: `Saved comment ${randomUUID()}`, draft: `Unsent draft ${randomUUID()}`,
    };
    const issue = await post(page.request, `companies/${company.id}/issues`, {
      title: terms.subject, description: terms.description, status: "todo",
    });
    await post(page.request, `issues/${issue.id}/comments`, { body: terms.comment, clientRequestId: randomUUID() });
    const url = `${origin}/${company.issuePrefix}/issues/${issue.identifier}`;
    const writer = await browser.newPage({ serviceWorkers: "block" });
    await post(writer.request, "auth/sign-in/email", { email, password });
    await writer.goto(url);
    await expect(writer.getByTestId("issue-detail-header").getByRole("heading", { name: terms.subject, exact: true })).toBeVisible();
    await expectTaskText(writer, terms);
    await expect(writer.getByText(terms.comment, { exact: true }).first()).toBeVisible();
    await composer(writer).fill(terms.draft);
    await expect.poll(() => writer.evaluate(id => localStorage.getItem(`paperclip:issue-comment-draft:${id}`), issue.id)).toContain(terms.draft);
    await writer.goto(`${origin}/favicon.svg`); // pagehide flushes the cache; no app runs here.
    const storageState = await writer.context().storageState();
    const saved = storageState.origins.find(o => o.origin === origin)!.localStorage.filter(item => item.name.startsWith("paperclip:query-cache:v1:"));
    for (const text of [terms.subject, terms.description, terms.comment]) expect(saved.some(item => item.value.includes(text))).toBe(true);

    // Confirm the owner without letting a fresh task read substitute for the saved task.
    const owner = await browser.newPage({ storageState, serviceWorkers: "block" });
    const data = gate();
    try {
      await owner.route("**/api/**", async route => {
        const pathname = new URL(route.request().url()).pathname;
        if (pathname !== sessionPath && pathname !== "/api/health") await data.pending;
        await route.continue();
      });
      const confirmed = owner.waitForResponse(r => new URL(r.url()).pathname === sessionPath);
      await owner.goto(url);
      expect((await confirmed).status()).toBe(200);
      await expect.poll(() => owner.title()).toContain(terms.subject);
      await expect(owner.getByTestId("issue-detail-header").getByRole("heading", { name: terms.subject, exact: true })).toBeVisible();
      await expectTaskText(owner, terms);
      await expect(owner.getByText(terms.comment, { exact: true }).first()).toBeVisible();
      await expect.poll(() => composer(owner).evaluate(el => el instanceof HTMLTextAreaElement ? el.value : el.textContent)).toContain(terms.draft);
      console.log("saved-task", JSON.stringify({ utc: new Date().toISOString(), scenario: "confirmed owner", documentTitle: true, subject: true, description: true, comment: true, draft: true }));
    } finally {
      data.open();
      await owner.close();
    }
    // Revoke the real login, keeping the browser's saved cookie and local storage intact.
    await post(writer.request, "auth/sign-out", {});
    await writer.close();

    for (const scenario of ["all reads held", "slow session"]) await test.step(scenario, async () => {
      const tab = await browser.newPage({ storageState, serviceWorkers: "block" });
      const release = gate();
      try {
        // Watch every frame, not just the final signed-out state. Include the browser title and unsent editor text.
        await tab.addInitScript(markers => {
          const seen: Record<string, number> = {};
          const sample = () => {
            const inputs = Array.from(document.querySelectorAll<HTMLInputElement | HTMLTextAreaElement>("textarea,input"), el => el.value);
            if (document.title.includes(markers.subject)) seen.documentTitle ??= performance.now();
            const text = [document.body?.innerText, ...inputs].join("\n");
            for (const [name, marker] of Object.entries(markers)) if (text.includes(marker)) seen[name] ??= performance.now();
            requestAnimationFrame(sample);
          };
          Object.assign(window, { savedTaskSeen: seen });
          requestAnimationFrame(sample);
        }, terms);
        await tab.route("**/api/**", async route => {
          const pathname = new URL(route.request().url()).pathname;
          if (pathname === sessionPath || (scenario === "all reads held" && pathname !== "/api/health")) await release.pending;
          await route.continue();
        });
        const requested = tab.waitForRequest(r => new URL(r.url()).pathname === sessionPath);
        const answer = tab.waitForResponse(r => new URL(r.url()).pathname === sessionPath);
        await tab.goto(url, { waitUntil: "commit" });
        await requested;
        // Cross the history deadline with all reads held, or let the other APIs refuse first.
        const until = await tab.evaluate(ms => performance.now() + ms, scenario === "all reads held" ? 16_000 : 2_000);
        await tab.waitForFunction(end => performance.now() >= end, until, { polling: "raf" });
        const snapshot = () => tab.evaluate(() => (window as unknown as { savedTaskSeen: Record<string, number> }).savedTaskSeen);
        const first = await snapshot();
        release.open();
        expect((await answer).status()).toBe(401);
        await expect(tab.getByRole("heading", { name: "Sign in to Paperclip" })).toBeVisible();
        const after = await snapshot();
        console.log("saved-task", JSON.stringify({ utc: new Date().toISOString(), scenario, first, after }));
        expect.soft(first).toEqual({});
        expect.soft(after).toEqual({});
      } finally {
        release.open();
        await tab.close();
      }
    });
  } finally {
    await stop();
  }
});
