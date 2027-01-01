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
// The headless shell does not keep pages. Use full Chromium locally and honor the CI browser.
test.use({
  channel: process.env.PAPERCLIP_PLAYWRIGHT_CHANNEL || "chromium",
  launchOptions: { ignoreDefaultArgs: ["--disable-back-forward-cache"] },
  screenshot: "off", video: "off", trace: "off",
});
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

    // A separate, same-origin document receives the verdict even when the task immediately reloads.
    // It runs no app code and keeps no reports in the storage cleared by sign-out.
    const observer = await context.newPage();
    await observer.goto(`${origin}/api/health`);
    await page.bringToFront();
    const taskPage = `${origin}/${first.issuePrefix}/issues/${task.identifier}`, otherPage = `${origin}/${second.issuePrefix}/issues`;
    type Observation = { stayedHidden: boolean; textAfterMs: number | null };
    type TaskWindow = Window & { taskProbe?: { channel: string; visible: () => boolean } };
    // Install before the app's pageshow handler. Only the original task document can report on its channel.
    await page.addInitScript(({ body, taskPage }) => {
      const target = window as TaskWindow;
      if (location.href !== taskPage || target.taskProbe) return;
      const channel = crypto.randomUUID();
      // Observe the boxes that contain the comment text, not their possibly visible wrappers.
      const markers = () => {
        const nodes = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT);
        const matches: Element[] = [];
        for (let node = nodes.nextNode(); node; node = nodes.nextNode()) {
          if (node.textContent === body && node.parentElement) matches.push(node.parentElement);
        }
        return matches;
      };
      const rendered = (node: Element) => node.checkVisibility({ visibilityProperty: true, opacityProperty: true });
      const visible = () => markers().some(rendered);
      target.taskProbe = { channel, visible };
      const returns: Observation[] = [];
      window.addEventListener("pageshow", event => {
        if (!event.persisted) return;
        const start = performance.now();
        const result: Observation = { stayedHidden: !visible(), textAfterMs: null };
        returns.push(result);
        // If the browser keeps the document again, carry every observation into its next return.
        // A hidden result is final only when the document leaves for good, never at pageshow.
        const report = () => {
          const sender = new BroadcastChannel(channel);
          sender.postMessage(returns);
          sender.close();
        };
        // Animation and resize callbacks can still change the DOM before paint.
        // Read the browser's intersection records instead of the DOM in either callback.
        let frame: number;
        let pending: IntersectionObserver | undefined;
        const candidates = new Set<Element>();
        const record = (entries: IntersectionObserverEntry[]) => {
          // isVisible proves visibility, not invisibility: even slight transparency or
          // a dot over an empty part of the box can make it false for readable text.
          const shown = entries.find(entry => entry.intersectionRect.width > 0 && entry.intersectionRect.height > 0 &&
            (("isVisible" in entry && entry.isVisible) || candidates.has(entry.target)));
          if (shown && result.textAfterMs === null) {
            result.stayedHidden = false;
            result.textAfterMs = Math.round(shown.time - start);
          }
        };
        const drain = () => {
          if (!pending) return;
          record(pending.takeRecords());
          pending.disconnect();
        };
        const stop = () => {
          cancelAnimationFrame(frame);
          changes.disconnect();
          drain();
        };
        const onHide = (exit: PageTransitionEvent) => {
          stop();
          if (visible()) result.stayedHidden = false;
          if (!exit.persisted || !result.stayedHidden) report();
        };
        const observe = () => {
          drain();
          // The API requires delay >= 100 for repeat notifications. Use just the initial
          // snapshot of a fresh observer for each frame, without waiting for repeats.
          pending = new IntersectionObserver(record, { trackVisibility: true, delay: 100 } as IntersectionObserverInit);
          candidates.clear();
          for (const node of markers()) {
            if (rendered(node)) candidates.add(node);
            pending.observe(node);
          }
        };
        // Re-arm on edits, including an ancestor hiding the marker before paint.
        // Only a browser record, never a mutation by itself, counts as a frame.
        const changes = new MutationObserver(observe);
        const sample = () => {
          observe();
          if (result.textAfterMs !== null) {
            stop();
            window.removeEventListener("pagehide", onHide, true);
            report();
            return;
          }
          frame = requestAnimationFrame(sample);
        };
        window.addEventListener("pagehide", onHide, { capture: true, once: true });
        changes.observe(document.documentElement, { subtree: true, childList: true, characterData: true, attributes: true });
        sample();
      }, { capture: true });
    }, { body: text, taskPage });

    const openTask = async (tab: Page) => {
      await tab.goto(taskPage);
      await expect(tab.getByText(text, { exact: true }).first()).toBeVisible({ timeout: 45_000 });
      const channel = await tab.evaluate(() => {
        const probe = (window as TaskWindow).taskProbe;
        if (!probe?.visible()) throw new Error("The visibility probe cannot see the task before leaving");
        return probe.channel;
      });
      const reports = await observer.evaluateHandle(name => {
        const received: Observation[] = [];
        const receiver = new BroadcastChannel(name);
        receiver.onmessage = event => received.push(...event.data);
        return received;
      }, channel);
      return async (scenario: string, timeout = 15_000) => {
        // A restore can immediately navigate again. Wait for the document's report, not a navigation commit.
        await tab.evaluate(() => history.back());
        await expect.poll(() => reports.jsonValue(), {
          timeout, message: `${scenario}: no visibility report from the restored task`,
        }).not.toHaveLength(0);
        const seen = await reports.jsonValue();
        console.log("back-after-signout", JSON.stringify({ utc: new Date().toISOString(), scenario, seen }));
        return seen;
      };
    };
    const signOut = async (tab: Page) => {
      await tab.getByRole("button", { name: "Open account menu" }).click();
      await tab.getByRole("button", { name: "Sign out" }).or(tab.getByRole("menuitem", { name: "Sign out" })).first().click();
    };
    const nothingShown = async (back: Awaited<ReturnType<typeof openTask>>, scenario: string) => {
      for (const result of await back(scenario)) {
        expect(result, `${scenario}: nothing of the kept page is shown`).toEqual({ stayedHidden: true, textAfterMs: null });
      }
    };
    const leave = async (tab: Page) => {
      const back = await openTask(tab);
      await tab.goto(otherPage); // A page of another company: the first one stays in the browser's memory.
      await expect(tab.getByRole("button", { name: "Open account menu" })).toBeVisible({ timeout: 45_000 });
      return back;
    };

    // Signed in, and the server gives no answer at all: the page is there at once.
    const signedIn = await leave(page);
    await context.route(`${origin}/api/**`, () => {});
    const [{ textAfterMs }] = await signedIn("signed in, no answer from the server", 10_000);
    expect(textAfterMs, "the signed-in task appeared in a frame").not.toBeNull();
    expect(textAfterMs).toBeLessThan(1_000);
    await context.unroute(`${origin}/api/**`);
    const owner = await page.evaluate(() => localStorage.getItem("paperclip:browser-data-owner"));

    // Signed out on the other page: Back shows nothing of the task, only the sign-in.
    const signedOut = await leave(page);
    await signOut(page);
    await expect(page).toHaveURL(/\/auth/, { timeout: 30_000 });
    await nothingShown(signedOut, "signed out on another page");
    await expect(page).toHaveURL(/\/auth/, { timeout: 30_000 });
    await expect(page.getByLabel("Password")).toBeVisible({ timeout: 30_000 });

    // Signed out on the page itself, in the order of a managed instance: the page records the sign-out and only then leaves.
    await post(page.request, "auth/sign-in/email", person);
    await context.route(`${origin}/api/health*`, async route => {
      const response = await route.fetch();
      await route.fulfill({ response, json: { ...await response.json(), cloud: { managed: true, stackSlug: "example", managedBy: "paperclip-cloud", cloudBaseUrl: origin } } });
    });
    await context.route(`${origin}/cloud/logout`, route => route.fulfill({ contentType: "text/html", body: "<h1>Signed out</h1>" }));
    await context.route(`${origin}/v1/stacks/example/entry-redirect?**`, route =>
      route.fulfill({ contentType: "text/html", body: "<h1>Cloud sign-in</h1>" }));
    const managed = await openTask(page);
    await signOut(page);
    await expect(page.getByRole("heading", { name: "Signed out" })).toBeVisible({ timeout: 30_000 });
    await context.clearCookies();
    await nothingShown(managed, "signed out on the page itself, then left");
    // The report precedes the reload's sign-in redirect. Let it finish before reusing this tab.
    await expect(page.getByRole("heading", { name: "Cloud sign-in" })).toBeVisible();
    await context.unroute(`${origin}/api/health*`);

    // Keep the original task before changing accounts, so the live app cannot navigate it away.
    await post(page.request, "auth/sign-in/email", person);
    const switched = await openTask(page);
    await page.goto(`${origin}/favicon.svg`);
    await context.clearCookies();
    const otherTab = await context.newPage();
    const { user } = await post(otherTab.request, "auth/sign-up/email", { name: "Another person", ...other });
    expect(user.id).not.toBe(owner);
    await otherTab.goto(`${origin}/`);
    await expect.poll(() => otherTab.evaluate(() => localStorage.getItem("paperclip:browser-data-owner")), { timeout: 30_000 }).toBe(user.id);
    await page.bringToFront();
    await nothingShown(switched, "another person signed in on a second tab");
  } finally { await stop(); }
});
