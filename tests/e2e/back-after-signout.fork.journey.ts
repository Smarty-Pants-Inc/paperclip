import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test, type APIRequestContext, type Page } from "@playwright/test";

// Ours. The browser keeps a page a person left in its memory, and Back shows it again as it was drawn. After a sign-out on
// another page nobody may see it; the person who is still signed in sees it at once, also while the server is away.
// Playwright turns that memory off; people have it on.
test.use({ launchOptions: { ignoreDefaultArgs: ["--disable-back-forward-cache"] }, screenshot: "off", video: "off", trace: "off" });
test.setTimeout(300_000);

/** The shared test server has no sign-in. Same built pages and launcher, own database, real browser sessions. */
async function authenticatedServer() {
  const socket = createServer().listen(0, "127.0.0.1");
  await once(socket, "listening");
  const address = socket.address();
  socket.close();
  await once(socket, "close");
  if (!address || typeof address === "string") throw new Error("Expected a loopback port");
  const origin = `http://127.0.0.1:${address.port}`;
  const home = await mkdtemp(path.join(tmpdir(), "back-signout-"));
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

test("Back shows a kept page at once to the person who is signed in, and to nobody after a sign-out", async ({ page, context }) => {
  const { origin, config, server, stop } = await authenticatedServer();
  const post = async (request: APIRequestContext, route: string, data: object) => {
    const response = await request.post(`${origin}/api/${route}`, { headers: { Origin: origin }, data });
    expect(response.ok(), `POST ${route.split("/")[0]}: ${response.status()}`).toBe(true);
    return response.json();
  };
  try {
    await expect.poll(async () => {
      if (server.exitCode !== null) throw new Error(`Authenticated server exited: ${server.exitCode}`);
      const response = await fetch(`${origin}/api/health`).catch(() => null);
      return response?.ok && (await response.json()).deploymentMode;
    }, { timeout: 90_000 }).toBe("authenticated");
    const person = { email: `${randomUUID()}@example.invalid`, password: randomUUID() }, other = { email: `${randomUUID()}@example.invalid`, password: randomUUID() };
    await post(page.request, "auth/sign-up/email", { name: "Example person", ...person });
    const invite = execFileSync(process.platform === "win32" ? "pnpm.cmd" : "pnpm", [
      "--filter", "@paperclipai/db", "exec", "tsx", path.resolve("packages/db/scripts/create-auth-bootstrap-invite.ts"),
      "--config", config, "--base-url", origin,
    ], { encoding: "utf8" }).trim();
    await post(page.request, `invites/${new URL(invite, origin).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
    const first = await post(page.request, "companies", { name: "First company" });
    const second = await post(page.request, "companies", { name: "Second company" });
    const text = `Private text ${randomUUID()}`;
    const task = await post(page.request, `companies/${first.id}/issues`, { title: "Example task", status: "backlog" });
    await post(page.request, `issues/${task.id}/comments`, { body: text });

    // What the page shows when the browser brings it back, in the order it happens, told by the page itself. It also tells
    // when there is nothing more to come: it was loaded anew, or it stayed and showed no text for 5 s.
    const seen: string[] = [], heard = new Set<string>();
    page.on("console", message => {
      const told = message.text();
      if (!told.startsWith("kept-page ") || heard.has(told)) return; // The browser repeats a page's old lines when it brings the page back.
      heard.add(told);
      seen.push(told.split(" ").slice(2).join(" "));
    });
    await context.addInitScript(body => {
      if (window !== window.top) return;
      const tell = (line: string) => console.log(`kept-page ${performance.timeOrigin + performance.now()} ${line}`);
      tell("loaded anew"); // A page from the browser's memory does not run this again.
      const visible = () => [...document.querySelectorAll("p, span, div")].some(node =>
        node.textContent === body && (node as HTMLElement).checkVisibility({ visibilityProperty: true }));
      let back = false;
      const post = BroadcastChannel.prototype.postMessage;
      BroadcastChannel.prototype.postMessage = function (message) {
        if (back) { back = false; tell("spoke to the other tabs"); } // Once is enough.
        return post.call(this, message);
      };
      window.addEventListener("pageshow", event => {
        if (!event.persisted) return;
        back = true;
        const start = performance.now();
        // The very first moment: what the browser may draw before any other code of the page has run.
        tell(`returned ${visible() ? "shown" : "hidden"}`);
        const sample = () => {
          if (visible()) tell(`text after ${Math.round(performance.now() - start)} ms`);
          else if (performance.now() - start < 5_000) requestAnimationFrame(sample);
          else tell("no text in 5 s");
        };
        requestAnimationFrame(sample);
      }, { capture: true });
    }, text);
    const taskPage = `${origin}/${first.issuePrefix}/issues/${task.identifier}`, otherPage = `${origin}/${second.issuePrefix}/issues`;
    const openTask = async (tab: Page) => {
      await tab.goto(taskPage);
      await expect(tab.getByText(text, { exact: true }).first()).toBeVisible({ timeout: 45_000 });
    };
    const signOut = async (tab: Page) => {
      await tab.getByRole("button", { name: "Open account menu" }).click();
      await tab.getByRole("button", { name: "Sign out" }).or(tab.getByRole("menuitem", { name: "Sign out" })).first().click();
    };
    const back = async (scenario: string) => {
      seen.length = 0;
      await page.goBack({ waitUntil: "commit" });
      await expect.poll(() => seen.some(line => /^(loaded|text|no text)/.test(line)), { message: `${scenario}: the page tells how it ended`, timeout: 30_000 }).toBe(true);
      console.log("back-after-signout", JSON.stringify({ utc: new Date().toISOString(), scenario, seen }));
      expect(seen[0], `${scenario}: the browser kept the page`).toMatch(/^returned/);
    };
    const nothingShown = async (scenario: string) => {
      await back(scenario);
      expect.soft(seen.filter(line => /shown|^text/.test(line)), `${scenario}: nothing of the kept page is shown`).toEqual([]);
      expect.soft(seen.filter(line => line.startsWith("spoke")), `${scenario}: the kept page shares no reads any more`).toEqual([]);
    };
    const leave = async (tab: Page) => {
      await openTask(tab);
      await tab.goto(otherPage); // A page of another company: the first one stays in the browser's memory.
      await expect(tab.getByRole("button", { name: "Open account menu" })).toBeVisible({ timeout: 45_000 });
    };

    // Signed in, and the server gives no answer at all: the kept page itself shows the text, it waits for nobody.
    await leave(page);
    await context.route(`${origin}/api/**`, () => {});
    await back("signed in, no answer from the server");
    const shown = seen.find(line => line.startsWith("text after"));
    expect(shown, "the kept page shows the text without an answer from the server").toBeDefined();
    expect(Number(/(\d+) ms/.exec(shown!)![1]), "ms until the text is there").toBeLessThan(1_000);
    await expect.poll(() => seen, { message: "and shares its reads with the other tabs again", timeout: 10_000 }).toContain("spoke to the other tabs");
    await context.unroute(`${origin}/api/**`);
    const owner = await page.evaluate(() => localStorage.getItem("paperclip:browser-data-owner"));

    // Signed out on the other page: Back shows nothing of the task, only the sign-in.
    await leave(page);
    await signOut(page);
    await expect(page).toHaveURL(/\/auth/, { timeout: 30_000 });
    await nothingShown("signed out on another page");
    await expect(page).toHaveURL(/\/auth/, { timeout: 30_000 });
    await expect(page.getByLabel("Password")).toBeVisible({ timeout: 30_000 });

    // Signed out on the page itself, in the order of a managed instance: the page records the sign-out and only then leaves.
    await post(page.request, "auth/sign-in/email", person);
    await context.route(`${origin}/api/health*`, async route => {
      const response = await route.fetch();
      await route.fulfill({ response, json: { ...await response.json(), cloud: { managed: true, stackSlug: "example", managedBy: "paperclip-cloud", cloudBaseUrl: origin } } });
    });
    await context.route(`${origin}/cloud/logout`, route => route.fulfill({ contentType: "text/html", body: "<h1>Signed out</h1>" }));
    await openTask(page);
    await signOut(page);
    await expect(page.getByRole("heading", { name: "Signed out" })).toBeVisible({ timeout: 30_000 });
    await context.clearCookies();
    await nothingShown("signed out on the page itself, then left");
    await context.unroute(`${origin}/api/health*`);

    // Another person has signed in on a second tab while this one still showed the task.
    await post(page.request, "auth/sign-in/email", person);
    await openTask(page);
    await context.clearCookies();
    const otherTab = await context.newPage();
    await post(otherTab.request, "auth/sign-up/email", { name: "Another person", ...other });
    await otherTab.goto(`${origin}/`);
    await expect.poll(() => otherTab.evaluate(() => localStorage.getItem("paperclip:browser-data-owner")), { timeout: 30_000 }).not.toBe(owner);
    await page.goto(`${origin}/favicon.svg`);
    await nothingShown("another person signed in on a second tab");
  } finally { await stop(); }
});
