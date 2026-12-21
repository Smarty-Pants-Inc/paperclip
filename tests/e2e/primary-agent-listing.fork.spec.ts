import { randomUUID } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { test, expect, type Browser, type BrowserContext, type Page } from "@playwright/test";

// A person shows and hides their own Smarty in other people's SMARTIES list, and nobody else can.
// Two made-up people on a throwaway authenticated server: Ann signs up first and claims the instance (so she is also
// its instance admin), Bea joins her company. Each one's browser is filmed. Setup goes through the product's own
// routes as the signed-in person; the switch is flipped on the Smarty's identity page.

const VIDEO_DIR = path.resolve("test-results/primary-agent-listing/videos");
const runId = Date.now();
const ann = { name: "Ann Archer", email: `ann-${runId}@example.test`, password: "listing-ann-password" };
const bea = { name: "Bea Burns", email: `bea-${runId}@example.test`, password: "listing-bea-password" };
const SWITCH = "Show my Smarty in SMARTIES";

async function filmedPage(browser: Browser, who: string): Promise<{ context: BrowserContext; page: Page }> {
  const dir = path.join(VIDEO_DIR, who);
  fs.mkdirSync(dir, { recursive: true });
  const context = await browser.newContext({ viewport: { width: 1280, height: 800 }, recordVideo: { dir, size: { width: 1280, height: 800 } } });
  return { context, page: await context.newPage() };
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

/** A call that must succeed. Its failure names the route and the status only: an expect() message would become a
 * Playwright step title, and these bodies and invite URLs carry throwaway tokens. */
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

const smarties = (page: Page) => page.getByRole("navigation", { name: "Workspace navigation" });
/** Another person's Smarty in the SMARTIES list, read only, in either of the row's forms: a button with its card,
 * or, once its person has a conversation with it, a link to that conversation named for the agent. */
const listedRow = (page: Page, agentName: string, owner: string) =>
  smarties(page).getByRole("button", { name: new RegExp(`^${agentName}, ${owner}'s Smarty, read only`) })
    .or(smarties(page).getByRole("link", { name: agentName, exact: true }));

test("a person hides and shows their own Smarty in SMARTIES, and nobody else can", async ({ browser, request }) => {
  const a = await filmedPage(browser, "1-ann");
  const b = await filmedPage(browser, "2-bea");
  try {
    // Ann signs up and claims the new server, then makes a TEST company and her Smarty (her first agent is hers).
    await signUp(a.page, ann);
    await ok(a.page, "POST", "/api/bootstrap/claim", {});
    const company = await ok<{ id: string; issuePrefix: string }>(a.page, "POST", "/api/companies", { name: `TEST Smarties listing ${runId}` });
    await ok(a.page, "PATCH", "/api/instance/settings/experimental", { enableAgentChat: true, enableClassicTaskInterface: false });
    // Ann's Smarty wakes on a message, so the run a message starts can be seen; its process exits at once.
    const agent = (name: string, wakeOnDemand = false) => ok<{ id: string; name: string }>(a.page, "POST", `/api/companies/${company.id}/agents`, {
      name, adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", "process.exit(0)"], graceSec: 1 },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand } },
    });
    const annSmarty = await agent("Ann's Smarty", true);
    // Ann's second agent, made now so that nothing its creation sets off is still arriving at the end of the test.
    const annSpare = await agent("Ann's spare");
    expect(await ok(a.page, "GET", `/api/companies/${company.id}/primary-agent/me`)).toMatchObject({ primaryAgentId: annSmarty.id });

    // Bea signs up, joins by Ann's invite, and Ann (instance admin) makes Bea's Smarty hers.
    const invite = await ok<{ token: string }>(a.page, "POST", `/api/companies/${company.id}/invites`, { allowedJoinTypes: "human", humanRole: "operator" });
    await signUp(b.page, bea);
    await ok(b.page, "POST", `/api/invites/${invite.token}/accept`, { requestType: "human" });
    const beaId = (await ok<{ user: { id: string } }>(b.page, "GET", "/api/auth/get-session")).user.id;
    const annId = (await ok<{ user: { id: string } }>(a.page, "GET", "/api/auth/get-session")).user.id;
    const beaSmarty = await agent("Bea's Smarty");
    await ok(a.page, "PUT", `/api/companies/${company.id}/primary-agents/${encodeURIComponent(beaId)}`, { primaryAgentId: beaSmarty.id });

    // Shown by default: Bea sees Ann's Smarty in her SMARTIES list.
    await b.page.goto(`/${company.issuePrefix}/dashboard`);
    await expect(listedRow(b.page, "Ann's Smarty", ann.name)).toBeVisible({ timeout: 45_000 });

    // Ann opens her own Smarty's identity page and turns the switch off.
    await a.page.goto(`/${company.issuePrefix}/agents/${annSmarty.id}/instructions`);
    const annSwitch = a.page.getByRole("switch", { name: SWITCH });
    await expect(annSwitch).toBeVisible({ timeout: 45_000 });
    await expect(annSwitch).toHaveAttribute("aria-checked", "true");
    await annSwitch.click();
    await expect(annSwitch).toHaveAttribute("aria-checked", "false", { timeout: 20_000 });
    // The panel says what "off" keeps, in both states.
    await expect(a.page.getByText("When off, it still gets messages, and you still see it.")).toBeVisible();

    // Hidden: Bea's list no longer has it; Ann still has her own Smarty as hers, and still sees Bea's.
    await b.page.reload();
    await expect(smarties(b.page).getByRole("link", { name: "Bea's Smarty" })).toBeVisible({ timeout: 45_000 });
    await expect(listedRow(b.page, "Ann's Smarty", ann.name)).toHaveCount(0);
    expect((await ok<Array<{ agentId: string }>>(b.page, "GET", `/api/companies/${company.id}/primary-agents`)).map(row => row.agentId)).not.toContain(annSmarty.id);
    await a.page.goto(`/${company.issuePrefix}/dashboard`);
    await expect(smarties(a.page).getByRole("link", { name: "Ann's Smarty" })).toBeVisible({ timeout: 45_000 });
    await expect(listedRow(a.page, "Bea's Smarty", bea.name)).toBeVisible();

    // When off, it still gets messages: Ann writes to her hidden Smarty in its conversation; the message is there,
    // and a run of her Smarty starts for it.
    const chat = await ok<{ id: string }>(a.page, "POST", `/api/companies/${company.id}/chats/${annSmarty.id}`);
    const sent = await ok<{ id: string }>(a.page, "POST", `/api/issues/${chat.id}/comments`, { body: "Please book the room for Thursday's launch review.", clientRequestId: randomUUID() });
    expect((await ok<Array<{ id: string }>>(a.page, "GET", `/api/issues/${chat.id}/comments`)).map(comment => comment.id)).toContain(sent.id);
    type Run = { startedAt: string | null; contextSnapshot?: { issueId?: string } | null };
    await expect.poll(async () => (await ok<Run[]>(a.page, "GET", `/api/companies/${company.id}/heartbeat-runs?agentId=${annSmarty.id}&limit=50`))
      .some(run => run.contextSnapshot?.issueId === chat.id && Boolean(run.startedAt)), { timeout: 60_000 }).toBe(true);
    // Bea still cannot open a chat with another person's Smarty, as before the switch: hiding it adds no way in.
    expect((await call(b.page, "POST", `/api/companies/${company.id}/chats/${annSmarty.id}`)).status).toBe(403);

    // Nobody else can: Bea has no switch on Ann's Smarty, and no route takes another person's choice.
    await b.page.goto(`/${company.issuePrefix}/agents/${annSmarty.id}/instructions`);
    await expect(b.page.getByRole("heading", { name: "Ann's Smarty" })).toBeVisible({ timeout: 45_000 });
    await expect(b.page.getByRole("switch", { name: SWITCH })).toHaveCount(0);
    // Hidden, it is still Ann's Smarty, so its name is still fixed for Bea: the page says so and offers no rename,
    // and the server refuses a rename.
    await expect(b.page.getByRole("heading", { name: "Ann's Smarty. This Smarty's name is fixed.", exact: true })).toBeVisible();
    expect((await ok<{ nameFixed?: boolean }>(b.page, "GET", `/api/agents/${annSmarty.id}`)).nameFixed).toBe(true);
    const rename = await call(b.page, "PATCH", `/api/agents/${annSmarty.id}`, { name: "Renamed by Bea" });
    expect(rename.status).toBe(403);
    expect(await ok(b.page, "GET", `/api/agents/${annSmarty.id}`)).toMatchObject({ name: "Ann's Smarty" });
    expect((await call(b.page, "PUT", `/api/companies/${company.id}/primary-agents/${encodeURIComponent(annId)}/listing`, { listed: true })).status).toBe(404);
    // Bea's own switch changes only her own Smarty.
    expect((await call(b.page, "PUT", `/api/companies/${company.id}/primary-agent/me/listing`, { listed: true })).status).toBe(200);
    // Ann is the instance admin, and still cannot choose for Bea: no switch on Bea's Smarty, no route.
    await a.page.goto(`/${company.issuePrefix}/agents/${beaSmarty.id}/instructions`);
    await expect(a.page.getByRole("heading", { name: "Bea's Smarty" })).toBeVisible({ timeout: 45_000 });
    await expect(a.page.getByRole("switch", { name: SWITCH })).toHaveCount(0);
    expect((await call(a.page, "PUT", `/api/companies/${company.id}/primary-agents/${encodeURIComponent(beaId)}/listing`, { listed: false })).status).toBe(404);
    // Ann's own Smarty, with its own key, cannot show itself again.
    const key = await ok<{ token: string }>(a.page, "POST", `/api/agents/${annSmarty.id}/keys`, { name: "listing proof" });
    // (A request with no person's cookies: only the agent's key.)
    const asAgent = await request.fetch(`/api/companies/${company.id}/primary-agent/me/listing`, {
      method: "PUT", data: { listed: true }, headers: { Authorization: `Bearer ${key.token}` }, failOnStatusCode: false,
    });
    expect(asAgent.status()).toBe(403);
    await b.page.goto(`/${company.issuePrefix}/dashboard`);
    await expect(smarties(b.page).getByRole("link", { name: "Bea's Smarty" })).toBeVisible({ timeout: 45_000 });
    await expect(listedRow(b.page, "Ann's Smarty", ann.name)).toHaveCount(0);

    // Ann turns it back on: it is in Bea's list again.
    await a.page.goto(`/${company.issuePrefix}/agents/${annSmarty.id}/instructions`);
    await expect(annSwitch).toHaveAttribute("aria-checked", "false", { timeout: 45_000 });
    await annSwitch.click();
    await expect(annSwitch).toHaveAttribute("aria-checked", "true", { timeout: 20_000 });
    await b.page.reload();
    await expect(listedRow(b.page, "Ann's Smarty", ann.name)).toBeVisible({ timeout: 45_000 });

    // Ann makes her spare agent her primary, and Bea opens its page: its name is fixed. Bea keeps that page open while
    // Ann goes back to her Smarty: without a reload, the page drops the fixed name of the agent that is nobody's
    // primary now, as the server lets it be renamed. (The spare never runs, so nothing else refreshes the page.)
    await ok(a.page, "PUT", `/api/companies/${company.id}/primary-agent/me`, { primaryAgentId: annSpare.id });
    await expect(listedRow(b.page, "Ann's spare", ann.name)).toBeVisible({ timeout: 45_000 });
    await b.page.goto(`/${company.issuePrefix}/agents/${annSpare.id}/instructions`);
    const spareFixed = b.page.getByRole("heading", { name: "Ann's spare. This Smarty's name is fixed.", exact: true });
    await expect(spareFixed).toBeVisible({ timeout: 45_000 });
    await ok(a.page, "PUT", `/api/companies/${company.id}/primary-agent/me`, { primaryAgentId: annSmarty.id });
    // The change reaches Bea's open page as a live event: her SMARTIES list shows Ann's Smarty again, and the same
    // event takes the fixed name off the spare.
    await expect(listedRow(b.page, "Ann's Smarty", ann.name)).toBeVisible({ timeout: 45_000 });
    await expect(spareFixed).toHaveCount(0);
    await expect(b.page.getByRole("heading", { name: "Ann's spare", exact: true })).toBeVisible();
    expect((await ok<{ nameFixed?: boolean }>(b.page, "GET", `/api/agents/${annSpare.id}`)).nameFixed).toBe(false);
  } finally {
    await a.context.close();
    await b.context.close();
  }
});
