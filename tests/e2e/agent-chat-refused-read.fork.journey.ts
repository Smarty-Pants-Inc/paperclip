import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test as base, type Page, type Request, type Response } from "@playwright/test";

// The shared server is local_trusted. Run the same build with sign-in and a private
// database. The fixture owns shutdown independently of page/context teardown.
const test = base.extend<{ site: { origin: string; config: string } }>({
  site: [async ({}, use) => {
    const started = Date.now();
    const socket = createServer().listen(0, "127.0.0.1");
    await once(socket, "listening");
    const address = socket.address();
    socket.close();
    await once(socket, "close");
    if (!address || typeof address === "string") throw new Error("Expected a loopback port");
    const origin = `http://127.0.0.1:${address.port}`;
    const home = await mkdtemp(path.join(tmpdir(), "refused-chat-"));
    const config = path.join(home, "config.json");
    try {
      const server = spawn(process.execPath, [
        "--import", path.resolve("cli/node_modules/tsx/dist/loader.mjs"), "tests/e2e/start-e2e-server.ts",
      ], {
        stdio: "ignore",
        env: {
          ...process.env, NODE_ENV: "test", PORT: String(address.port), PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: config,
          PAPERCLIP_API_URL: origin, PAPERCLIP_BIND: "loopback", PAPERCLIP_DEPLOYMENT_MODE: "authenticated",
          PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", PAPERCLIP_E2E_BUILD_UI: "0", PAPERCLIP_OPEN_ON_LISTEN: "false",
          PAPERCLIP_UI_DEV_MIDDLEWARE: "false", BETTER_AUTH_SECRET: randomUUID(),
        },
      });
      const closed = once(server, "close");
      try {
        await once(server, "spawn");
        await expect.poll(async () => {
          if (server.exitCode !== null || server.signalCode) throw new Error("Chat server exited during startup");
          const response = await fetch(`${origin}/api/health`, { signal: AbortSignal.timeout(5_000) }).catch(() => null);
          return response?.ok && (await response.json()).deploymentMode;
        }, { timeout: 240_000 }).toBe("authenticated");
        console.log("server ready ms", Date.now() - started);
        await use({ origin, config });
      } finally {
        server.kill("SIGTERM");
        const force = setTimeout(() => server.kill("SIGKILL"), 15_000);
        try {
          await closed;
        } finally {
          clearTimeout(force);
        }
      }
    } finally {
      // The server's materialized skill files are read-only, so some can stay behind.
      await rm(home, { recursive: true, force: true }).catch(() => undefined);
    }
  }, { timeout: 270_000 }],
});

async function send(page: Page, body: string) {
  await page.getByTestId("task-chat-composer-input").last().locator('[contenteditable="true"],textarea').first().fill(body);
  await page.getByTestId("task-chat-composer-send").last().click();
}

// Start listening before sending. The POST and unrelated 403s (including roster
// reads) aren't evidence. A slow outstanding chat GET isn't quiet either.
async function checkRefusal(page: Page, issueId: string, chatPath: string, message: string) {
  const issuePath = `/api/issues/${issueId}`;
  const pending = new Set<Request>();
  const counts = new Map<string, number>();
  let timer: NodeJS.Timeout | undefined;
  let showingError = false;
  let listening = true;
  let resolve!: () => void;
  let reject!: (error: Error) => void;
  const stopped = new Promise<void>((ok, fail) => { resolve = ok; reject = fail; });
  function checkQuiet() {
    clearTimeout(timer);
    if (listening && showingError && counts.size && pending.size === 0) timer = setTimeout(resolve, 2_000);
  }
  function start(request: Request) {
    if (request.method() !== "GET") return;
    const { pathname } = new URL(request.url());
    if (pathname !== chatPath && pathname !== issuePath && !pathname.startsWith(issuePath + "/")) return;
    pending.add(request);
    checkQuiet();
  }
  function count(response: Response) {
    if (!pending.has(response.request()) || ![403, 404].includes(response.status())) return;
    const key = new URL(response.url()).pathname.replace(issuePath, "/issue").replace(chatPath, "/chat");
    const n = (counts.get(key) ?? 0) + 1;
    counts.set(key, n);
    if (n === 10) reject(new Error(`GET ${key} refused 10 times`));
  }
  function finish(request: Request) {
    if (pending.delete(request)) checkQuiet();
  }
  page.on("request", start).on("response", count).on("requestfinished", finish).on("requestfailed", finish);
  const alert = page.locator('[data-query-view="error"]');
  const notice = alert.getByText(message).first();
  try {
    await Promise.all([
      stopped,
      (async () => {
        await send(page, "One more message");
        await expect(alert.first()).toBeVisible({ timeout: 0 });
        if (await alert.getByText("Issue not found").first().isVisible()) console.log("notice Issue not found");
        await expect(notice, `show “${message}” after a refused chat read`).toBeVisible({ timeout: 0 });
        showingError = true;
        checkQuiet();
      })(),
    ]);
    expect(await notice.isVisible(), message).toBe(true);
    console.log("at rest", message, JSON.stringify(Object.fromEntries(counts)));
  } finally {
    listening = false;
    clearTimeout(timer);
    page.off("request", start).off("response", count).off("requestfinished", finish).off("requestfailed", finish);
  }
}

// Playwright copies request URLs, headers and cookies into its errors and its
// report, with tracing off too. Set-up carries invites and sign-in cookies, so it
// uses fetch, and a failure names only the step and the status.
const setupError = (step: string, result: string) => new Error(`Set-up failed: ${step} (${result})`);

function signedOutPerson(origin: string) {
  const cookies = new Map<string, string>();
  async function call(step: string, method: "GET" | "POST" | "DELETE", route: string, data?: object) {
    let result = "no answer";
    try {
      const response = await fetch(`${origin}/api/${route}`, {
        method,
        headers: {
          Origin: origin, "Content-Type": "application/json",
          Cookie: [...cookies].map(([name, value]) => `${name}=${value}`).join("; "),
        },
        body: data && JSON.stringify(data),
      });
      result = `status ${response.status}`;
      for (const cookie of response.headers.getSetCookie()) {
        const [, name, value] = /^([^=]+)=([^;]*)/.exec(cookie) ?? [];
        if (name) cookies.set(name, value);
      }
      const text = await response.text();
      if (response.ok) return text ? JSON.parse(text) : null;
    } catch {
      // The cause can quote the request. The step and the status are enough.
    }
    throw setupError(step, result);
  }
  return { call, cookies };
}
type Person = ReturnType<typeof signedOutPerson>;

async function prepareChat(site: { origin: string; config: string }, page: Page) {
  const { origin, config } = site;
  const owner = signedOutPerson(origin);
  const member = signedOutPerson(origin);
  async function signUp(person: Person, name: string) {
    const email = `${randomUUID()}@example.invalid`;
    await person.call(`sign up ${name}`, "POST", "auth/sign-up/email", { name, email, password: randomUUID() });
    return email;
  }
  await signUp(owner, "Company owner");
  let invite: string;
  try {
    invite = execFileSync(process.platform === "win32" ? "pnpm.cmd" : "pnpm", [
      "--filter", "@paperclipai/db", "exec", "tsx", path.resolve("packages/db/scripts/create-auth-bootstrap-invite.ts"),
      "--config", config, "--base-url", origin,
    ], { encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] }).trim();
  } catch {
    throw setupError("create the first invite", "command failed");
  }
  const accept = (person: Person, step: string, url: string) =>
    person.call(step, "POST", `invites/${new URL(url, origin).pathname.split("/").at(-1)}/accept`, { requestType: "human" });
  await accept(owner, "accept the first invite", invite);
  const company = await owner.call("create the company", "POST", "companies", { name: "Refused chat" });
  const scope = `companies/${company.id}`;
  const createAgent = (name: string) => owner.call("create an agent", "POST", `${scope}/agents`, {
    name, adapterType: "process", adapterConfig: { command: "true" },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
  });
  await createAgent("Owner primary");
  const agent = await createAgent("Shared agent");
  const join = await owner.call("invite the member", "POST", `${scope}/invites`, { allowedJoinTypes: "human", humanRole: "operator" });
  const email = await signUp(member, "Chat member");
  await accept(member, "accept the member invite", join.inviteUrl);
  const { members } = await owner.call("list the members", "GET", `${scope}/members`);
  const membership = members.find((row: { user?: { email: string } }) => row.user?.email === email);
  const chatRoute = `${scope}/chats/${agent.id}`;
  const chatPath = `/api/${chatRoute}`;
  const url = `${origin}/${company.issuePrefix}/chats/${agent.id}`;
  try {
    await page.context().addCookies([...member.cookies].map(([name, value]) =>
      ({ name, value, url: origin, httpOnly: true, sameSite: "Lax" as const })));
  } catch {
    throw setupError("sign the browser in", "cookies refused");
  }
  async function seed(body: string) {
    const chat = await member.call("open a chat", "POST", chatRoute, {});
    await member.call("write the first message", "POST", `issues/${chat.id}/comments`, { body, clientRequestId: randomUUID() });
    return chat.id as string;
  }
  return { url, scope, agent, chatPath, membership, owner, seed };
}

async function goToTasks(page: Page, phone: boolean) {
  const nav = phone ? page.getByTestId("mobile-tab-bar") : page.getByRole("navigation", { name: "Workspace navigation" });
  const tasks = nav.locator('a[href$="/issues"]');
  if (phone) await tasks.tap();
  else await tasks.click();
  await page.waitForURL(u => u.pathname.endsWith("/issues"));
  await expect(page.locator('[data-query-view="error"]')).toHaveCount(0);
}

async function quickReturn(page: Page, chatPath: string, deletedId: string, phone: boolean) {
  const url = page.url();
  const timeOrigin = await page.evaluate(() => performance.timeOrigin);
  await goToTasks(page, phone);

  const chatRead = (r: Response) => new URL(r.url()).pathname === chatPath;
  const reads: Response[] = [];
  const record = (r: Response) => {
    if (r.request().method() === "GET" && chatRead(r)) reads.push(r);
  };
  page.on("response", record);
  await page.goBack();
  await page.waitForURL(url);
  const clock = await page.evaluate(() => ({ origin: performance.timeOrigin, ms: Math.round(performance.now()) }));
  console.log("return ms since load", clock.ms);
  expect(clock.origin, "no reload").toBe(timeOrigin);
  expect(clock.ms, "return inside the early answer's lifetime").toBeLessThan(30_000);
  await expect(page.getByText("No messages yet.", { exact: true }).first()).toBeVisible();
  page.off("response", record);
  expect(reads.length, "fresh chat read on Back").toBeGreaterThan(0);
  expect(reads[0].status()).toBe(200);
  expect(await reads[0].json()).toBeNull();
  expect(await page.evaluate(() => performance.now())).toBeLessThan(30_000);

  const body = "First message in the replacement chat";
  const [created, comment] = await Promise.all([
    page.waitForResponse(r => r.request().method() === "POST" && chatRead(r)),
    page.waitForResponse(r => r.request().method() === "POST" && /^\/api\/issues\/[^/]+\/comments$/.test(new URL(r.url()).pathname)),
    send(page, body),
  ]);
  expect(created.ok()).toBe(true);
  const { id } = await created.json();
  expect(id).not.toBe(deletedId);
  expect(new URL(comment.url()).pathname).toBe(`/api/issues/${id}/comments`);
  expect(comment.status()).toBe(201);
  await expect(page.getByText(body, { exact: true }).first()).toBeVisible();
  console.log("sent to new issue", { reads: reads.length, created: created.status(), comment: comment.status() });
}

test.setTimeout(60_000);
// Sign-in and invite traffic must not enter traces.
test.use({
  serviceWorkers: "block",
  video: process.env.PAPERCLIP_REFUSED_CHAT_VIDEO === "1" ? "on" : "off",
  trace: "off",
});

for (const viewport of [{ width: 1280, height: 900 }, { width: 390, height: 844 }]) {
  const phone = viewport.width === 390;
  test.describe(phone ? "phone" : "desktop", () => {
    test.use({ viewport, isMobile: phone, hasTouch: phone });
    test("a member can read the listed chat while its own reads return 500", async ({ site, page }) => {
      const { url, scope, agent, chatPath, seed } = await prepareChat(site, page);
      const body = "A message in the listed conversation";
      const id = await seed(body);
      const listPath = `/api/${scope}/chats`;
      const message = page.getByTestId("task-chat-history-content").getByText(body, { exact: true }).first();
      const started = Date.now();
      let pending = 0;
      let lastRead = started;
      let failures = 0;
      page.on("response", r => {
        if (new URL(r.url()).pathname === chatPath && r.status() === 500) {
          failures++;
          console.log("chat GET 500", failures, Date.now() - started, "ms");
        }
      });
      await page.route(u => u.pathname === chatPath || u.pathname.endsWith(`/chats/${agent.id}/bootstrap`), async route => {
        if (route.request().method() !== "GET") return route.continue();
        pending++;
        await route.fulfill({ status: 500, json: { error: "Internal server error" } });
        lastRead = Date.now();
        pending--;
      });
      // Let the direct read start retrying before the real list arrives. Otherwise
      // a fast list can seed a cold open before the detail ever fails.
      const retry = page.waitForResponse(r =>
        new URL(r.url()).pathname === chatPath && r.status() === 500 && failures >= 2);
      await page.route(u => u.pathname === listPath, async route => {
        await retry;
        await route.continue();
      });
      const [list] = await Promise.all([
        page.waitForResponse(r => new URL(r.url()).pathname === listPath && r.ok()),
        retry,
        page.goto(url),
      ]);
      expect(await list.json()).toContainEqual(expect.objectContaining({ id }));
      expect(await page.evaluate(() => innerWidth)).toBe(viewport.width);

      async function expectReadableAtRest(visit: string) {
        await expect(message, `${visit}: show the message without pressing Retry`).toBeVisible({ timeout: 20_000 });
        const visible = Date.now();
        // Longer than either retry gap for a 500. A new read restarts the observation.
        await expect.poll(() => pending ? 0 : Date.now() - Math.max(lastRead, visible), {
          message: `${visit}: chat reads stop while 500s continue`,
        }).toBeGreaterThanOrEqual(3_000);
        expect(await message.isVisible()).toBe(true);
        expect(failures, "bounded chat GETs").toBeLessThan(10);
        console.log("500 at rest", visit, { failures, visibleMs: visible - started, quietMs: Date.now() - lastRead });
      }
      await expectReadableAtRest("first visit");
      await goToTasks(page, phone);
      await page.goBack();
      await page.waitForURL(url);
      await expectReadableAtRest("Back");
    });

    test("a member's open chat stops reading after deletion and after losing access", async ({ site, page }) => {
      const started = Date.now();
      const { url, scope, agent, chatPath, membership, owner, seed } = await prepareChat(site, page);
      async function open(body: string) {
        const id = await seed(body);
        const reads: string[] = [];
        const count = (r: Request) => {
          if (r.method() === "GET") reads.push(new URL(r.url()).pathname);
        };
        page.on("request", count);
        const [early] = await Promise.all([
          page.waitForResponse(r => new URL(r.url()).pathname.endsWith(`/chats/${agent.id}/bootstrap`) && r.ok()),
          page.waitForResponse(r => new URL(r.url()).pathname === `/api/${scope}/chats` && r.ok()),
          page.goto(url),
          expect(page.getByText(body, { exact: true }).first()).toBeVisible({ timeout: 0 }),
        ]);
        page.off("request", count);
        expect((await early.json()).chat?.id).toBe(id);
        expect(await page.evaluate(() => innerWidth)).toBe(viewport.width);
        console.log("open GETs", JSON.stringify({
          width: viewport.width, total: reads.length, api: reads.filter(p => p.startsWith("/api/")).length,
          bootstrap: reads.filter(p => p.endsWith(`/chats/${agent.id}/bootstrap`)).length,
          detail: reads.filter(p => p === chatPath).length, list: reads.filter(p => p === `/api/${scope}/chats`).length,
          issue: reads.filter(p => p.startsWith(`/api/issues/${id}`)).length,
        }));
        return id;
      }

      await test.step("owner deletes the open chat", async () => {
        const id = await open("A chat that will be deleted");
        await owner.call("delete the chat", "DELETE", `issues/${id}`);
        await checkRefusal(page, id, chatPath, "Issue not found");
        await test.step("Tasks then Back without reloading opens a writable empty chat", () =>
          quickReturn(page, chatPath, id, phone));
      });
      await test.step("owner removes the member while a chat is open", async () => {
        const id = await open("A chat the member will lose");
        await owner.call("remove the member", "POST", `${scope}/members/${membership.id}/archive`, {});
        await checkRefusal(page, id, chatPath, "User does not have access to this company");
      });
      console.log("journey ms excluding server startup", Date.now() - started);
    });
  });
}
