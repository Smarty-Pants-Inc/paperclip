import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp } from "node:fs/promises";
import { removeTestHome } from "../helpers/remove-test-home.js";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test, type APIRequestContext, type BrowserContext, type Page } from "@playwright/test";

// PAPERCLIP_E2E_SAVED_CHAT_REALTIME=1 observes the same deadlines in wall time instead of advancing Chromium's clock.
const realTime = process.env.PAPERCLIP_E2E_SAVED_CHAT_REALTIME === "1";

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
    removeTestHome(home);
  } };
}

function gate() {
  let open!: () => void;
  const pending = new Promise<void>(resolve => { open = resolve; });
  return { open, pending };
}

test.setTimeout(300_000);
test.use({ screenshot: "off", video: "off", trace: "off" });

async function setupCompany(
  page: Page,
  member: BrowserContext,
  { origin, config, server }: Pick<Awaited<ReturnType<typeof authenticatedServer>>, "origin" | "config" | "server">,
) {
  const headers = { Origin: origin };
  async function post(request: APIRequestContext, route: string, data: object) {
    const response = await request.post(`${origin}/api/${route}`, { headers, data });
    expect(response.ok(), `POST ${route.split("/")[0]}: ${response.status()}`).toBe(true);
    return response.json();
  }
  async function signUp(request: APIRequestContext, name: string, password = randomUUID()) {
    const email = `${randomUUID()}@example.invalid`;
    await post(request, "auth/sign-up/email", { name, email, password });
    return email;
  }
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
  const password = randomUUID();
  const email = await signUp(member.request, "Chat member", password);
  await accept(member.request, join.inviteUrl);
  const { members } = await (await page.request.get(`${origin}/api/${scope}/members`)).json();
  const membership = members.find((row: { user?: { email: string } }) => row.user?.email === email);
  return { headers, post, company, scope, agent, email, password, membership };
}

test("saved chat stays concealed past the history deadline until the browser session is verified", async ({ browser, page }) => {
  const { origin, config, server, stop } = await authenticatedServer();
  const member = await browser.newContext({ serviceWorkers: "block" });
  try {
    const { headers, post, company, scope, agent, email, password, membership } =
      await setupCompany(page, member, { origin, config, server });
    const chat = await post(member.request, `${scope}/chats/${agent.id}`, {});
    const text = `Saved message ${randomUUID()}`;
    await post(member.request, `issues/${chat.id}/comments`, { body: text, clientRequestId: randomUUID() });
    const url = `${origin}/${company.issuePrefix}/chats/${agent.id}`;
    const bootstrap = `/api/companies/by-prefix/${company.issuePrefix}/chats/${agent.id}/bootstrap`;
    const saved = (tab: Page) => tab.evaluate(body => Object.keys(localStorage).some(key =>
      key.startsWith("paperclip:query-cache:v1:") && localStorage.getItem(key)?.includes(body)), text);
    const savedRefs = (tab: Page) => tab.evaluate(({ id, identifier }) => Object.keys(localStorage).some(key => {
      if (!key.startsWith("paperclip:query-cache:v1:") || key.endsWith(":active")) return false;
      const queries = JSON.parse(localStorage.getItem(key)!).state.queries;
      return queries.some((query: { queryKey: string[] }) => {
        if (!["issues", "agent-chat", "agent-chats"].includes(query.queryKey[0])) return false;
        const data = JSON.stringify(query);
        return data.includes(id) || (identifier && data.includes(identifier));
      });
    }), { id: chat.id, identifier: chat.identifier });
    const first = await member.newPage();
    await first.goto(url);
    await expect(first.getByText(text, { exact: true }).first()).toBeVisible();
    await first.goto(`${origin}/favicon.svg`); // pagehide flushes the cache; no app runs here.
    await expect.poll(() => saved(first)).toBe(true);
    const storageState = await member.storageState();
    await first.close();
    const setStatus = async (status: "active" | "suspended") => {
      const response = await page.request.patch(`${origin}/api/${scope}/members/${membership.id}`, { headers, data: { status } });
      expect(response.ok()).toBe(true);
    };
    const afterPaint = (tab: Page) => tab.evaluate(() =>
      new Promise<void>(resolve => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
    // Sample rendered text through the entire hold, not just the last frame.
    const monitor = (tab: Page) => tab.evaluateHandle(body => {
      const state = { exposed: false };
      function sample() {
        if (document.body?.innerText.includes(body)) state.exposed = true;
        else requestAnimationFrame(sample);
      }
      sample();
      return state;
    }, text);
    const crossDeadline = async (tab: Page, ms: number) => {
      const deadline = await tab.evaluate(delay => Date.now() + delay, ms);
      if (!realTime) await tab.clock.fastForward(ms);
      await tab.waitForFunction(end => Date.now() >= end, deadline);
      await afterPaint(tab);
    };
    const receipt = (scenario: string, result: object) =>
      console.log("saved-chat", JSON.stringify({ utc: new Date().toISOString(), scenario, ...result }));

    // Run one renderer at a time. Both 404 cases use the suspended membership;
    // restore it before the member deletes their own disposable conversation.
    const cases = ["confirmed", "expired", "signed out", "signed out while reconnecting", "other member", "suspended", "before adoption", "deleted"];
    for (const scenario of cases) await test.step(scenario, async () => {
      if (scenario === "before adoption") return checkSlowEntry();
      const context = await browser.newContext({ storageState, serviceWorkers: "block" });
      const tab = await context.newPage();
      const message = tab.getByText(text, { exact: true }).first();
      const prefix = gate(), rest = gate();
      const reconnecting = scenario === "signed out while reconnecting";
      let healthReads = 0;
      try {
        if (!realTime) await tab.clock.install();
        if (scenario === "expired" || scenario === "other member") await context.clearCookies();
        if (scenario === "other member") await context.addCookies(await page.context().cookies());
        if (scenario === "signed out" || reconnecting) {
          // End an independent login without clearing the browser's saved state.
          await context.clearCookies();
          await post(context.request, "auth/sign-in/email", { email, password });
          await post(context.request, "auth/sign-out", {});
        }
        if (scenario === "suspended") await setStatus("suspended");
        if (scenario === "deleted") {
          await setStatus("active");
          const deleted = await member.request.delete(`${origin}/api/issues/${chat.id}`, { headers });
          expect(deleted.ok()).toBe(true);
        }
        await tab.route("**/api/**", async route => {
          const pathname = new URL(route.request().url()).pathname;
          if (pathname === bootstrap) await prefix.pending;
          else if (pathname === "/api/health") {
            // Allow startup, then stall the probe triggered by the refused
            // live socket so its timeout puts the signed-out tab in recovery.
            if (reconnecting && ++healthReads > 1) await rest.pending;
          } else if (!(scenario === "confirmed" && pathname === "/api/auth/get-session")) await rest.pending;
          await route.continue();
        });
        await tab.goto(url, { waitUntil: "commit" });
        const watch = await monitor(tab);
        const loading = tab.getByTestId("task-chat-history-loading");
        await expect(loading).toBeVisible();
        await expect(message).not.toBeVisible();
        await afterPaint(tab);
        if (scenario !== "deleted") {
          if (reconnecting) await expect.poll(() => healthReads).toBeGreaterThan(1);
          receipt(scenario, { held: true });
          await crossDeadline(tab, 16_000);
          if (scenario === "confirmed") {
            await expect(message).toBeVisible();
            await expect(tab.getByText("Some task history is still loading.")).toBeVisible();
          } else {
            expect.soft(await watch.evaluate(state => state.exposed), scenario).toBe(false);
            expect.soft(await loading.isVisible(), scenario).toBe(true);
          }
          receipt(scenario, { after16s: await message.isVisible(), exposed: await watch.evaluate(state => state.exposed), loading: await loading.isVisible() });
        }
        // Only the prefix read may run: no later read can mask a stale record.
        const answer = tab.waitForResponse(response => new URL(response.url()).pathname === bootstrap);
        prefix.open();
        const response = await answer;
        const signedOut = scenario === "expired" || scenario === "signed out" || reconnecting;
        expect(response.status()).toBe(signedOut ? 401 : scenario === "suspended" ? 404 : 200);
        if (scenario === "other member" || scenario === "deleted") expect((await response.json()).chat).toBeNull();
        if (scenario !== "confirmed") {
          await expect.configure({ soft: true }).poll(() => saved(tab), { timeout: 5_000, message: scenario }).toBe(false);
          await expect.soft(message, scenario).not.toBeVisible({ timeout: 5_000 });
        }
        await afterPaint(tab);
        receipt(scenario, { status: response.status(), saved: await saved(tab), visible: await message.isVisible() });
        rest.open();
        if (signedOut) {
          await expect(tab.getByRole("heading", { name: "Sign in to Paperclip" })).toBeVisible();
          receipt(scenario, { signIn: true });
        } else if (scenario === "suspended") {
          await expect(tab.getByText("No organization access", { exact: true })).toBeVisible();
          receipt(scenario, { noAccess: true });
        } else if (scenario === "deleted" || scenario === "other member") {
          const draft = tab.getByTestId("task-chat-composer-input").locator('[contenteditable="true"]');
          await expect.soft(draft).toBeVisible();
          await expect.soft(draft).toBeEditable();
          await expect.soft(tab.locator('[data-query-view="error"]')).toHaveCount(0);
          await expect(message).not.toBeVisible();
          receipt(scenario, { draft: await draft.isVisible(), errors: await tab.locator('[data-query-view="error"]').count() });
        }
      } finally {
        prefix.open();
        rest.open();
        await context.close();
      }
    });

    async function checkSlowEntry() {
      const context = await browser.newContext({ storageState, serviceWorkers: "block" });
      const tab = await context.newPage();
      const entry = gate(), requested = gate(), rest = gate();
      try {
        if (!realTime) await tab.clock.install();
        await tab.route(/\/assets\/index-[^/]+\.js$/, async route => {
          requested.open();
          await entry.pending;
          await route.continue();
        });
        await tab.route("**/api/**", async route => {
          const pathname = new URL(route.request().url()).pathname;
          if (pathname !== bootstrap && pathname !== "/api/health") await rest.pending;
          await route.continue();
        });
        const answer = tab.waitForResponse(response => new URL(response.url()).pathname === bootstrap);
        await tab.goto(url, { waitUntil: "commit" });
        const [response] = await Promise.all([answer, requested.pending]);
        expect(response.status()).toBe(404);
        expect(await saved(tab)).toBe(true);
        expect(await savedRefs(tab)).toBe(true);
        const watch = await monitor(tab);
        // Age the real inline response beyond the bootstrap sharing window.
        receipt("before adoption", { status: response.status(), saved: true });
        await crossDeadline(tab, 31_100);
        entry.open();
        await tab.waitForLoadState("domcontentloaded");
        await expect.configure({ soft: true }).poll(() => saved(tab)).toBe(false);
        await afterPaint(tab);
        const refs = await savedRefs(tab);
        const exposed = await watch.evaluate(state => state.exposed);
        receipt("after adoption", { saved: await saved(tab), refs, exposed });
        expect.soft(refs).toBe(false);
        expect(exposed).toBe(false);
      } finally {
        entry.open();
        rest.open();
        await context.close();
      }
    }
  } finally {
    await member.close();
    await stop();
  }
});

for (const [device, viewport] of Object.entries({
  desktop: { width: 1280, height: 900 },
  phone: { width: 390, height: 844 },
})) {
  test(`task privacy follows its parent and project on ${device}`, async ({ page, browser }) => {
    await page.setViewportSize(viewport);
    page.setDefaultTimeout(15_000);
    const { origin, config, server, stop } = await authenticatedServer();
    const member = await browser.newContext({ viewport, serviceWorkers: "block" });
    try {
      const { company, scope, headers, post, membership } = await setupCompany(page, member, { origin, config, server });
      const memberId = (await (await member.request.get(`${origin}/api/auth/get-session`)).json()).user.id;
      const prefix = `${origin}/${company.issuePrefix}`;
      const task = (title: string, fields: object) => post(page.request, `${scope}/issues`, { title, status: "backlog", ...fields });
      const parent = await task("Private parent", { visibility: "private" });
      const child = await task("Child for review", { parentId: parent.id });
      const project = await post(page.request, `${scope}/projects`, { name: "Private reports", visibility: "private" });
      const report = await task("Team forecast", { projectId: project.id });
      const issueUrl = (id: string) => `${origin}/api/issues/${id}`;
      const read = async (id: string) => {
        const result = await page.request.get(issueUrl(id));
        expect(result.status()).toBe(200);
        return result.json();
      };
      const actions = page.getByRole("button", { name: "More task actions" }).last();
      const openMenu = async (issue: { identifier: string }) => {
        await page.goto(`${prefix}/issues/${issue.identifier}`);
        await actions.click();
      };
      const makePublic = page.getByRole("button", { name: "Make public", exact: true });
      const cannotPublish = async (id: string) => {
        await expect(makePublic).toBeDisabled();
        const refused = await page.request.patch(issueUrl(id), { headers, data: { visibility: "open" } });
        expect(refused.status()).toBe(422);
        expect((await read(id)).visibility).toBe("private");
      };

      await test.step("the owner cannot publish before an access check or under a private parent", async () => {
        const constraints = `${issueUrl(child.id)}/privacy-constraints`;
        await page.clock.install();
        const held = gate();
        const started = page.waitForRequest(constraints);
        await page.route(constraints, async route => {
          await held.pending;
          await route.abort("failed");
        });
        try {
          await openMenu(child);
          await started;
          await expect(makePublic).toBeDisabled();
        } finally { held.open(); }
        const retry = page.getByRole("button", { name: "Retry access check" });
        // Advance the product's transient-read backoff, leaving the network
        // unavailable until the app offers its own manual retry.
        await expect.poll(async () => {
          if (!await retry.isVisible()) await page.clock.fastForward(15_000);
          return retry.isVisible();
        }).toBe(true);
        await expect(makePublic).toBeDisabled();
        await page.unroute(constraints);
        const checked = page.waitForResponse(constraints);
        await retry.click();
        expect(await (await checked).json()).toMatchObject({ publicBlockedBy: "parent" });
        await expect(retry).toBeHidden();
        await cannotPublish(child.id);
        expect((await member.request.get(issueUrl(child.id))).status()).toBe(404);
      });

      await test.step("opening the parent permits a separate, confirmed child change", async () => {
        await openMenu(parent);
        await makePublic.click();
        const confirm = page.getByRole("alertdialog");
        await expect(confirm).toContainText("leave its personal project");
        expect((await read(parent.id)).visibility).toBe("private");
        await confirm.getByRole("button", { name: "Make public" }).click();
        await expect(confirm).toBeHidden();
        expect((await read(parent.id)).visibility).toBe("open");
        expect((await read(child.id)).visibility).toBe("private");
        await openMenu(child);
        await makePublic.click();
        await confirm.getByRole("button", { name: "Make public" }).click();
        await expect(confirm).toBeHidden();
        expect((await member.request.get(issueUrl(child.id))).status()).toBe(200);
      });

      await test.step("removing a project member removes inherited task access", async () => {
        await post(page.request, `projects/${project.id}/access-members`, { subjectType: "user", subjectId: memberId });
        const other = await member.newPage();
        await other.goto(`${prefix}/issues/${report.identifier}`);
        await expect(other.getByTestId("issue-detail-header").getByRole("heading", { name: report.title })).toBeVisible();
        await openMenu(report);
        await cannotPublish(report.id);
        const share = page.getByRole("button", { name: "Share…", exact: true });
        await share.click();
        const sheet = page.getByRole("dialog");
        await expect(sheet.getByText("Chat member", { exact: true })).toBeVisible();
        await page.keyboard.press("Escape");
        // As in the fast flows, change routes without reloading. A new
        // document would discard the very audience cache this checks.
        await page.evaluate(path => {
          history.pushState({}, "", path);
          dispatchEvent(new PopStateEvent("popstate", { state: {} }));
        }, `/${company.issuePrefix}/projects/${project.id}/configuration`);
        await page.getByRole("button", { name: "Manage access" }).click();
        const remove = page.getByRole("button", { name: "Remove Chat member" });
        await expect(remove).toBeVisible();
        // Dialog autofocus can open the people picker over the member list.
        const picker = page.getByPlaceholder("Search people and agents");
        if (await picker.isVisible()) await picker.press("Escape");
        await remove.click();
        await expect(remove).toHaveCount(0);
        const denied = await member.request.get(issueUrl(report.id));
        expect(denied.status()).toBe(404);
        expect(await denied.text()).not.toContain(report.title);
        await other.reload();
        await expect(other.locator('[data-query-view="error"]').first()).toBeVisible();
        await expect(other.getByText(report.title, { exact: true })).toHaveCount(0);
        await page.keyboard.press("Escape");
        await page.goBack();
        await actions.click();
        const audience = page.waitForResponse(`${issueUrl(report.id)}/access-grants`);
        await share.click();
        expect((await (await audience).json()).some((grant: { subjectId: string }) => grant.subjectId === memberId)).toBe(false);
        await expect(sheet).toBeVisible();
        await expect(sheet.getByText("Chat member", { exact: true })).toHaveCount(0);
        await other.close();
      });

      await test.step("a new membership check supersedes the saved board access", async () => {
        const tab = await member.newPage();
        const url = `${prefix}/issues/${child.identifier}`;
        await tab.goto(url);
        await expect(tab.getByTestId("issue-detail-header").getByRole("heading", { name: child.title })).toBeVisible();
        await tab.goto(`${origin}/favicon.svg`); // Flush the page cache before suspension.
        expect(await tab.evaluate(companyId => Object.keys(localStorage).some(key => {
          if (!key.startsWith("paperclip:query-cache:v1:") || !key.endsWith(":root")) return false;
          const record = JSON.parse(localStorage.getItem(key)!);
          return record?.state?.queries?.some((q: { queryKey: string[]; state: { data: { companyIds?: string[] } } }) =>
            q.queryKey[1] === "current-board-access" && q.state.data.companyIds?.includes(companyId));
        }), company.id)).toBe(true);
        const suspended = await page.request.patch(`${origin}/api/${scope}/members/${membership.id}`, {
          headers, data: { status: "suspended" },
        });
        expect(suspended.ok()).toBe(true);
        // Let the real session check settle first. A later read may not mask
        // reuse of the old board access for this same member.
        const rest = gate();
        try {
          await tab.route("**/api/**", async route => {
            const path = new URL(route.request().url()).pathname;
            if (path !== "/api/auth/get-session" && path !== "/api/health") await rest.pending;
            await route.continue();
          });
          const checked = tab.waitForResponse(`${origin}/api/auth/get-session`);
          await tab.goto(url);
          const session = await (await checked).json();
          expect(session.boardBootstrap.boardAccess).toMatchObject({ userId: memberId, companyIds: [] });
          await expect(tab.getByRole("heading", { name: "No organization access" })).toBeVisible();
          await expect(tab.getByText(child.title, { exact: true })).toHaveCount(0);
          const denied = await member.request.get(issueUrl(child.id));
          expect([403, 404]).toContain(denied.status());
          expect(await denied.text()).not.toContain(child.title);
        } finally { rest.open(); }
      });
    } finally {
      await member.close();
      await stop();
    }
  });
}
