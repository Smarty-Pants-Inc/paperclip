import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test, type APIRequestContext, type Browser, type BrowserContext, type Page } from "@playwright/test";

async function authenticatedServer() {
  const socket = createServer().listen(0, "127.0.0.1");
  await once(socket, "listening");
  const address = socket.address();
  socket.close();
  await once(socket, "close");
  if (!address || typeof address === "string") throw new Error("Expected a loopback port");
  const origin = `http://127.0.0.1:${address.port}`;
  const home = await mkdtemp(path.join(tmpdir(), "unverified-surfaces-"));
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
    // The agent runs here; its run logs live under `home`, so the folder is kept, not removed.
  } };
}

function gate() {
  let open!: () => void;
  const pending = new Promise<void>(resolve => { open = resolve; });
  return { open, pending };
}

type Frame = { f: number; ms: number; url: string; title: string; exposed: string[]; text: string };

async function installFrameSampler(tab: Page, secrets: string[], log: Frame[]) {
  await tab.exposeBinding("__recordUnverifiedSurfaceFrame", (_source, row: Frame) => { log.push(row); });
  await tab.addInitScript(({ needles }: { needles: string[] }) => {
    const started = performance.now();
    let frame = 0;
    function sample() {
      const text = (document.body?.innerText ?? "").replace(/\s+/g, " ");
      const fields = Array.from(document.querySelectorAll<HTMLInputElement | HTMLTextAreaElement | HTMLElement>(
        "input,textarea,[contenteditable='true']",
      )).map(el => ("value" in el ? String((el as HTMLInputElement).value ?? "") : el.textContent ?? "")).join(" ");
      const seen = `${document.title} ${text} ${fields}`;
      const row = {
        f: frame, ms: Math.round(performance.now() - started), url: location.pathname,
        title: document.title, exposed: needles.filter(needle => seen.includes(needle)), text: text.slice(0, 220),
      };
      try { (window as unknown as { __recordUnverifiedSurfaceFrame?: (value: Frame) => void }).__recordUnverifiedSurfaceFrame?.(row); } catch { /* page closing */ }
      frame += 1;
      requestAnimationFrame(sample);
    }
    requestAnimationFrame(sample);
  }, { needles: secrets });
}

const afterPaint = (tab: Page) => tab.evaluate(() =>
  new Promise<void>(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));

type Fixture = {
  origin: string; prefix: string; userId: string; ownerName: string; companyName: string; agentName: string;
  chatPreview: string; taskTitle: string; chatUrl: string; chatsUrl: string; mineUrl: string; taskUrl: string;
  storageState: Awaited<ReturnType<BrowserContext["storageState"]>>;
};

async function signUp(request: APIRequestContext, origin: string, name: string) {
  const email = `${randomUUID()}@example.invalid`;
  const password = randomUUID();
  const response = await request.post(`${origin}/api/auth/sign-up/email`, { headers: { Origin: origin }, data: { name, email, password } });
  expect(response.ok(), `sign-up ${response.status()}`).toBe(true);
  return { email, password };
}

async function seedSurfaceFixture(browser: Browser, origin: string, config: string): Promise<Fixture> {
  const headers = { Origin: origin };
  const post = async (request: APIRequestContext, route: string, data: object) => {
    const response = await request.post(`${origin}/api/${route}`, { headers, data });
    expect(response.ok(), `POST ${route.split("/")[0]}: ${response.status()}`).toBe(true);
    return response.json();
  };
  const accept = (request: APIRequestContext, url: string) =>
    post(request, `invites/${new URL(url, origin).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
  const tag = randomUUID().slice(0, 8);
  const ownerName = `Saved owner ${tag}`;
  const companyName = `Saved company ${tag}`;
  const agentName = `Saved agent ${tag}`;
  const chatPreview = `Saved chat preview ${tag}`;
  const taskTitle = `Saved task ${tag}`;

  const ownerContext = await browser.newContext({ serviceWorkers: "block" });
  const page = await ownerContext.newPage();
  await signUp(page.request, origin, ownerName);
  const invite = execFileSync(process.platform === "win32" ? "pnpm.cmd" : "pnpm", [
    "--filter", "@paperclipai/db", "exec", "tsx", path.resolve("packages/db/scripts/create-auth-bootstrap-invite.ts"),
    "--config", config, "--base-url", origin,
  ], { encoding: "utf8" }).trim();
  await accept(page.request, invite);
  const session = await (await page.request.get(`${origin}/api/auth/get-session`)).json();
  const userId = session.user.id as string;
  const company = await post(page.request, "companies", { name: companyName });
  const scope = `companies/${company.id}`;
  const agent = await post(page.request, `${scope}/agents`, {
    name: agentName, adapterType: "process",
    adapterConfig: { command: process.execPath, args: [path.resolve("tests/e2e/fixtures/agent-chat.mjs")], graceSec: 1 },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
  });
  const primary = await page.request.put(`${origin}/api/${scope}/primary-agent/me`, {
    headers, data: { primaryAgentId: agent.id },
  });
  expect(primary.ok(), `set primary agent: ${primary.status()}`).toBe(true);
  const chat = await post(page.request, `${scope}/chats/${agent.id}`, {});
  // The agent's own run writes the reply that the surfaces show; the member's message does not hold its text.
  await post(page.request, `issues/${chat.id}/comments`, {
    body: `fixture:${Buffer.from(JSON.stringify({ action: "reply", text: chatPreview })).toString("base64url")}`,
    clientRequestId: randomUUID(),
  });
  await expect.poll(async () => {
    const listed = await (await page.request.get(`${origin}/api/issues/${chat.id}/comments?order=asc`)).json();
    const comments: { authorAgentId?: string | null; body: string }[] = Array.isArray(listed) ? listed : listed.comments ?? [];
    return comments.some(comment => comment.authorAgentId && comment.body.includes(chatPreview));
  }, { timeout: 60_000 }).toBe(true);
  const task = await post(page.request, `${scope}/issues`, {
    title: taskTitle, description: "Surface fixture", status: "todo", priority: "medium", assigneeUserId: userId,
  });
  const inbox = await page.request.get(`${origin}/api/${scope}/inbox/mine`, { headers });
  expect(inbox.ok(), `inbox mine: ${inbox.status()}`).toBe(true);
  expect(JSON.stringify(await inbox.json())).toContain(taskTitle);

  const prefix = company.issuePrefix;
  const fixture = {
    origin, prefix, userId, ownerName, companyName, agentName, chatPreview, taskTitle,
    chatUrl: `${origin}/${prefix}/chats/${agent.id}`,
    chatsUrl: `${origin}/${prefix}/chats`,
    mineUrl: `${origin}/${prefix}/issues?view=mine`,
    taskUrl: `${origin}/${prefix}/issues/${task.id}`,
  };
  // Save every surface's reads in the owner's cache before ending the server session.
  for (const [url, needle] of [
    [fixture.chatUrl, chatPreview],
    [fixture.chatsUrl, chatPreview],
    [fixture.mineUrl, taskTitle],
    [fixture.taskUrl, taskTitle],
  ] as const) {
    await page.goto(url);
    await expect(page.getByText(needle).first()).toBeVisible({ timeout: 25_000 });
    await afterPaint(page);
    await page.waitForFunction((savedText: string) => {
      const prefix = "paperclip:query-cache:v1:";
      for (let i = 0; i < localStorage.length; i += 1) {
        const key = localStorage.key(i);
        if (key?.startsWith(prefix) && (localStorage.getItem(key) ?? "").includes(savedText)) return true;
      }
      return false;
    }, needle, { timeout: 25_000 });
  }
  await page.goto(`${origin}/favicon.svg`);
  const storageState = await ownerContext.storageState();
  await ownerContext.close();
  return { ...fixture, storageState };
}

async function runSignedOutReopen(
  browser: Browser,
  fixture: Fixture,
  routePath: string,
  needles: string[],
) {
  const context = await browser.newContext({ storageState: fixture.storageState, serviceWorkers: "block" });
  const tab = await context.newPage();
  const frames: Frame[] = [];
  const identityGate = gate();
  const restGate = gate();
  let identitySeen = false;
  await tab.route("**/api/**", async route => {
    const pathname = new URL(route.request().url()).pathname;
    if (pathname === "/api/health") return route.continue();
    if (pathname === "/api/auth/get-session") {
      identitySeen = true;
      await identityGate.pending;
      return route.continue();
    }
    await restGate.pending;
    return route.continue();
  });
  await installFrameSampler(tab, needles, frames);
  try {
    const cookieHeader = (await context.cookies()).map(cookie => `${cookie.name}=${cookie.value}`).join("; ");
    const signOutContext = await browser.newContext({ serviceWorkers: "block" });
    const signedOut = await signOutContext.request.post(`${fixture.origin}/api/auth/sign-out`, {
      headers: { Origin: fixture.origin, Cookie: cookieHeader }, data: {}, timeout: 20_000,
    });
    expect(signedOut.ok()).toBe(true);
    await signOutContext.close();

    await tab.goto(`${fixture.origin}${routePath}`, { waitUntil: "commit" });
    await expect.poll(() => identitySeen, { timeout: 30_000 }).toBe(true);
    await expect.poll(() => frames.length, { timeout: 30_000 }).toBeGreaterThan(60);
    const held = frames.map(frame => ({ ...frame, exposed: [...frame.exposed] }));
    const exposed = held.filter(frame => frame.exposed.length > 0);
    console.log("unverified-surfaces", JSON.stringify({
      utc: new Date().toISOString(), route: routePath, heldFrames: held.length,
      exposedHeldFrames: exposed.length, firstExposed: exposed[0] ?? null,
      lastFrame: held[held.length - 1] ?? null,
      buildMeta: await tab.evaluate(() => document.querySelector('meta[name="paperclip-build-commit"]')?.getAttribute("content") ?? null),
    }));
    expect.soft(exposed.length, `saved private text shown before identity answer on ${routePath}`).toBe(0);
  } finally {
    identityGate.open();
    restGate.open();
    await context.close().catch(() => {});
  }
}

test.setTimeout(300_000);
test.use({ screenshot: "off", video: "off", trace: "off" });

for (const surface of [
  {
    name: "sidebar conversation rows",
    route: (f: Fixture) => `/${f.prefix}/chats`,
    needles: (f: Fixture) => [f.chatPreview, f.agentName, f.companyName, f.ownerName],
  },
  {
    name: "inbox and task list cards",
    route: (f: Fixture) => `/${f.prefix}/issues?view=mine`,
    needles: (f: Fixture) => [f.taskTitle, f.agentName, f.companyName, f.ownerName],
  },
  {
    name: "attention page cards and sidebar",
    route: (f: Fixture) => `/${f.prefix}/decisions`,
    needles: (f: Fixture) => [f.taskTitle, f.agentName, f.companyName, f.ownerName],
  },
  {
    name: "page title and breadcrumbs",
    route: (f: Fixture) => `/${f.prefix}/issues/${new URL(f.taskUrl).pathname.split("/").at(-1)}`,
    needles: (f: Fixture) => [f.taskTitle, f.companyName],
  },
] as const) {
  test(`${surface.name} paint no saved private text while identity is held after sign-out`, async ({ browser }) => {
    const { origin, config, server, stop } = await authenticatedServer();
    try {
      await expect.poll(async () => {
        if (server.exitCode !== null) throw new Error(`Authenticated server exited: ${server.exitCode}`);
        const response = await fetch(`${origin}/api/health`).catch(() => null);
        return response?.ok && (await response.json()).deploymentMode;
      }, { timeout: 90_000 }).toBe("authenticated");
      const fixture = await seedSurfaceFixture(browser, origin, config);
      await runSignedOutReopen(browser, fixture, surface.route(fixture), surface.needles(fixture));
    } finally {
      await stop();
    }
  });
}

test("verified owner still sees every saved surface at once while other reads are held", async ({ browser }) => {
  const { origin, config, server, stop } = await authenticatedServer();
  try {
    await expect.poll(async () => {
      if (server.exitCode !== null) throw new Error(`Authenticated server exited: ${server.exitCode}`);
      const response = await fetch(`${origin}/api/health`).catch(() => null);
      return response?.ok && (await response.json()).deploymentMode;
    }, { timeout: 90_000 }).toBe("authenticated");
    const fixture = await seedSurfaceFixture(browser, origin, config);
    const context = await browser.newContext({ storageState: fixture.storageState, serviceWorkers: "block" });
    const tab = await context.newPage();
    const restGate = gate();
    await tab.route("**/api/**", async route => {
      const pathname = new URL(route.request().url()).pathname;
      if (pathname === "/api/health" || pathname === "/api/auth/get-session") return route.continue();
      await restGate.pending;
      return route.continue();
    });
    try {
      await tab.goto(fixture.chatsUrl);
      await expect(tab.getByText(fixture.chatPreview).first()).toBeVisible({ timeout: 25_000 });
      await expect(tab.getByText(fixture.agentName).first()).toBeVisible();
      await expect(tab.getByText(fixture.companyName).first()).toBeVisible();
      await expect(tab.getByText(fixture.ownerName).first()).toBeVisible();

      await tab.goto(fixture.mineUrl);
      await expect(tab.getByText(fixture.taskTitle).first()).toBeVisible({ timeout: 25_000 });

      await tab.goto(`${fixture.origin}/${fixture.prefix}/decisions`);
      await expect(tab.getByText(fixture.companyName).first()).toBeVisible({ timeout: 25_000 });
      await expect(tab.getByText(fixture.ownerName).first()).toBeVisible();

      await tab.goto(fixture.taskUrl);
      await expect(tab.getByRole("heading", { name: fixture.taskTitle }).first()).toBeVisible({ timeout: 25_000 });
      await expect(tab).toHaveTitle(new RegExp(fixture.taskTitle.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")));
      console.log("unverified-surfaces", JSON.stringify({
        utc: new Date().toISOString(), scenario: "verified-owner-control", title: await tab.title(),
      }));
    } finally {
      restGate.open();
      await context.close().catch(() => {});
    }
  } finally {
    await stop();
  }
});
