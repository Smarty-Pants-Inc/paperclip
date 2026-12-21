import fs from "node:fs";
import path from "node:path";
import { test, expect, type Browser, type BrowserContext, type Page } from "@playwright/test";

// An open sidebar follows the operator's mark of principal agents without a reload.
// Three made-up people on a throwaway authenticated server: Ann signs up first and claims the instance (so she is its
// instance admin and the person who changes the mark), Bea joins her company and keeps her sidebar open on a desktop
// and on a phone, and Cal is an operator account whose helper agent is its main agent. Setup and the mark go through
// the product's own routes as the signed-in person. After the first load Bea's two pages are never reloaded.

const VIDEO_DIR = path.resolve("test-results/sidebar-follows-mark/videos");
const runId = Date.now();
const ann = { name: "Ann Archer", email: `ann-${runId}@example.test`, password: "mark-ann-password" };
const bea = { name: "Bea Burns", email: `bea-${runId}@example.test`, password: "mark-bea-password" };
const cal = { name: "Cal Operator", email: `cal-${runId}@example.test`, password: "mark-cal-password" };

const DESKTOP = { width: 1440, height: 900 };
const PHONE = { width: 390, height: 844 };

async function filmedContext(browser: Browser, who: string, viewport: { width: number; height: number }, extra: Parameters<Browser["newContext"]>[0] = {}): Promise<BrowserContext> {
  const dir = path.join(VIDEO_DIR, who);
  fs.mkdirSync(dir, { recursive: true });
  return browser.newContext({ viewport, recordVideo: { dir, size: viewport }, ...extra });
}

/** The person's own browser calls the product's API, as the app does (same origin, the person's session). */
async function call<T = unknown>(page: Page, method: string, url: string, data?: unknown) {
  const result = await page.evaluate(async ({ method, url, data }) => {
    const response = await fetch(url, {
      method, credentials: "include",
      headers: data === undefined ? undefined : { "Content-Type": "application/json" },
      body: data === undefined ? undefined : JSON.stringify(data),
    });
    return { status: response.status, text: await response.text() };
  }, { method, url, data });
  let body: unknown = null;
  try { body = result.text ? JSON.parse(result.text) : null; } catch { body = result.text; }
  return { status: result.status, body: body as T };
}

/** A call that must succeed. Its failure names the route and the status only: these bodies carry throwaway tokens. */
async function ok<T = unknown>(page: Page, method: string, url: string, data?: unknown) {
  const result = await call<T>(page, method, url, data);
  if (result.status >= 300) throw new Error(`${method} ${url.replace(/\/invites\/[^/]+/, "/invites/<token>")} answered ${result.status}`);
  return result.body;
}

/** The sign-up page, as a person uses it. */
async function signUp(page: Page, person: typeof ann) {
  await page.goto("/auth");
  await page.getByRole("button", { name: "Create one" }).click();
  await page.getByLabel("Name").fill(person.name);
  await page.getByLabel("Email").fill(person.email);
  await page.getByLabel("Password").fill(person.password);
  await page.getByRole("button", { name: "Create Account" }).click();
  await expect(page).not.toHaveURL(/\/auth/, { timeout: 30_000 });
}

const smarties = (page: Page) => page.getByRole("navigation", { name: "Workspace navigation" }).first();
/** Another person's main agent in the sidebar's list, read only, in either of the row's forms: a button with its card,
 * or, once its person has a conversation with it, a link to that conversation named for the agent. */
const listedRow = (page: Page, agentName: string, owner: string) =>
  smarties(page).getByRole("button", { name: new RegExp(`^${agentName}, ${owner}'s \\w+, read only`) })
    .or(smarties(page).getByRole("link", { name: agentName, exact: true }));

test("an open sidebar follows the operator's mark of principal agents, set, emptied and cleared", async ({ browser }, testInfo) => {
  const a = await filmedContext(browser, "1-ann", DESKTOP);
  const c = await browser.newContext({ viewport: DESKTOP });
  const b = await filmedContext(browser, "2-bea-desktop", DESKTOP);
  let phoneContext: BrowserContext | null = null;
  try {
    const annPage = await a.newPage();
    const calPage = await c.newPage();
    const desktop = await b.newPage();

    // Ann signs up and claims the new server, then makes a TEST company and her own main agent (her first hire).
    await signUp(annPage, ann);
    await ok(annPage, "POST", "/api/bootstrap/claim", {});
    const company = await ok<{ id: string; issuePrefix: string }>(annPage, "POST", "/api/companies", { name: `TEST sidebar follows mark ${runId}` });
    await ok(annPage, "PATCH", "/api/instance/settings/experimental", { enableAgentChat: true, enableClassicTaskInterface: false });
    const agent = (name: string) => ok<{ id: string; name: string }>(annPage, "POST", `/api/companies/${company.id}/agents`, {
      name, adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", "process.exit(0)"], graceSec: 1 },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
    });
    const annAgent = await agent("Ann's main agent");
    expect(await ok(annPage, "GET", `/api/companies/${company.id}/primary-agent/me`)).toMatchObject({ primaryAgentId: annAgent.id });

    // Cal (operator account) and Bea (principal) join by Ann's invites. Ann makes an agent the main agent of each.
    const join = async (page: Page, person: typeof ann, humanRole: string) => {
      const invite = await ok<{ token: string }>(annPage, "POST", `/api/companies/${company.id}/invites`, { allowedJoinTypes: "human", humanRole });
      await signUp(page, person);
      await ok(page, "POST", `/api/invites/${invite.token}/accept`, { requestType: "human" });
      return (await ok<{ user: { id: string } }>(page, "GET", "/api/auth/get-session")).user.id;
    };
    const calId = await join(calPage, cal, "operator");
    const beaId = await join(desktop, bea, "owner");
    const helper = await agent("Cal's helper");
    const beaAgent = await agent("Bea's main agent");
    await ok(annPage, "PUT", `/api/companies/${company.id}/primary-agents/${encodeURIComponent(calId)}`, { primaryAgentId: helper.id });
    await ok(annPage, "PUT", `/api/companies/${company.id}/primary-agents/${encodeURIComponent(beaId)}`, { primaryAgentId: beaAgent.id });

    // Bea opens her sidebar on a desktop and on a phone. Nothing is marked: she sees Ann's and Cal's main agents.
    const phoneState = await b.storageState();
    phoneContext = await filmedContext(browser, "3-bea-phone", PHONE, { isMobile: true, hasTouch: true, storageState: phoneState });
    const phone = await phoneContext.newPage();
    await desktop.goto(`/${company.issuePrefix}/dashboard`);
    await phone.goto(`/${company.issuePrefix}/dashboard`);
    await phone.getByRole("button", { name: /^Open sidebar/ }).first().click();
    const views = [["desktop", desktop], ["phone", phone]] as const;
    const shot = async (step: string) => {
      for (const [form, page] of views) await page.screenshot({ path: testInfo.outputPath(`${step}-${form}.png`) });
    };
    for (const [, page] of views) {
      await expect(smarties(page).getByRole("link", { name: "Bea's main agent" })).toBeVisible({ timeout: 45_000 });
      await expect(listedRow(page, "Ann's main agent", ann.name)).toBeVisible({ timeout: 45_000 });
      await expect(listedRow(page, "Cal's helper", cal.name)).toBeVisible();
    }
    await shot("1-unmarked");

    // Ann (instance admin) marks her own and Bea's main agents. Bea's open sidebar drops Cal's helper, no reload.
    const mark = (principalAgentIds: string[] | null) => call(annPage, "PATCH", "/api/instance/settings/experimental", { principalAgentIds });
    expect((await mark([annAgent.id, beaAgent.id])).status).toBe(200);
    for (const [, page] of views) {
      await expect(listedRow(page, "Cal's helper", cal.name)).toHaveCount(0, { timeout: 30_000 });
      await expect(listedRow(page, "Ann's main agent", ann.name)).toBeVisible();
      await expect(smarties(page).getByRole("link", { name: "Bea's main agent" })).toBeVisible();
    }
    await shot("2-marked");

    // An empty mark lists no other person's main agent. Bea keeps her own row.
    expect((await mark([])).status).toBe(200);
    for (const [, page] of views) {
      await expect(listedRow(page, "Ann's main agent", ann.name)).toHaveCount(0, { timeout: 30_000 });
      await expect(listedRow(page, "Cal's helper", cal.name)).toHaveCount(0);
      await expect(smarties(page).getByRole("link", { name: "Bea's main agent" })).toBeVisible();
    }
    await shot("3-empty");

    // Clearing the mark lists every other person's main agent again, even while an older list read is still out on
    // Bea's desktop. A repeat of the empty mark makes her page read the list; the server answers that read (no other
    // person) before the clear, and the answer reaches the page only after the page has handled the clear's live event.
    // That event also rereads Bea's own main agent in the same step, so that reread shows the event was handled.
    const listPath = `/api/companies/${company.id}/primary-agents`;
    const mePath = `/api/companies/${company.id}/primary-agent/me`;
    let releaseHeld!: () => void;
    const held = new Promise<void>((resolve) => { releaseHeld = resolve; });
    let heldRead!: () => void;
    const listReadOut = new Promise<void>((resolve) => { heldRead = resolve; });
    await desktop.route((url) => url.pathname === listPath, async (route) => {
      const answer = await route.fetch();
      heldRead();
      await held;
      await route.fulfill({ response: answer });
    }, { times: 1 });
    const meAfterRepeat = desktop.waitForResponse((response) => new URL(response.url()).pathname === mePath);
    expect((await mark([])).status).toBe(200);
    await listReadOut;
    await meAfterRepeat;
    const meAfterClear = desktop.waitForRequest((request) => new URL(request.url()).pathname === mePath);
    expect((await mark(null)).status).toBe(200);
    await meAfterClear;
    releaseHeld();
    for (const [, page] of views) {
      await expect(listedRow(page, "Ann's main agent", ann.name)).toBeVisible({ timeout: 30_000 });
      await expect(listedRow(page, "Cal's helper", cal.name)).toBeVisible({ timeout: 30_000 });
    }
    await shot("4-cleared");
  } finally {
    await a.close();
    await c.close();
    await b.close();
    await phoneContext?.close();
  }
});
