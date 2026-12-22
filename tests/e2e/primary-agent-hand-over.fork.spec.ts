import fs from "node:fs";
import path from "node:path";
import { test, expect, type Browser, type BrowserContext, type Page } from "@playwright/test";

// A person chooses what happens when somebody else's agent gives their main agent work, and a task that was handed over
// shows who gave it and when. Two made-up people on a throwaway authenticated server: Ann signs up first and claims the
// instance, Bea joins her company. Setup goes through the product's own routes; the choice is made on the page.

const OUT_DIR = path.resolve("test-results/primary-agent-hand-over");
const VIDEO_DIR = path.join(OUT_DIR, "videos");
const runId = Date.now();
type Person = { name: string; email: string; password: string };
const ann: Person = { name: "Ann Archer", email: `ann-over-${runId}@example.test`, password: "hand-over-ann-password" };
const bea: Person = { name: "Bea Burns", email: `bea-over-${runId}@example.test`, password: "hand-over-bea-password" };
const CHOICE = "When someone else's agent gives it work";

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
async function signUp(page: Page, person: Person) {
  await page.goto("/auth");
  await page.getByRole("button", { name: "Create one" }).click();
  await page.getByLabel("Name").fill(person.name);
  await page.getByLabel("Email").fill(person.email);
  await page.getByLabel("Password").fill(person.password);
  await page.getByRole("button", { name: "Create Account" }).click();
  await expect(page).not.toHaveURL(/\/auth/, { timeout: 30_000 });
}

test("a person chooses how work from others reaches their main agent, and the task says who handed it over and when", async ({ browser, request }) => {
  const a = await filmedPage(browser, "1-ann");
  const b = await filmedPage(browser, "2-bea");
  try {
    await signUp(a.page, ann);
    await ok(a.page, "POST", "/api/bootstrap/claim", {});
    const company = await ok<{ id: string; issuePrefix: string }>(a.page, "POST", "/api/companies", { name: `TEST Hand-over ${runId}` });
    const agent = (name: string) => ok<{ id: string }>(a.page, "POST", `/api/companies/${company.id}/agents`, {
      name, adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", "process.exit(0)"], graceSec: 1 },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } });
    const annSmarty = await agent("Ann's Smarty");
    const invite = await ok<{ token: string }>(a.page, "POST", `/api/companies/${company.id}/invites`, { allowedJoinTypes: "human", humanRole: "operator" });
    await signUp(b.page, bea);
    await ok(b.page, "POST", `/api/invites/${invite.token}/accept`, { requestType: "human" });
    const userId = async (page: Page) => (await ok<{ user: { id: string } }>(page, "GET", "/api/auth/get-session")).user.id;
    const [annId, beaId] = [await userId(a.page), await userId(b.page)];
    const beaSmarty = await agent("Bea's Smarty");
    await ok(a.page, "PUT", `/api/companies/${company.id}/primary-agents/${encodeURIComponent(beaId)}`, { primaryAgentId: beaSmarty.id });
    const key = await ok<{ token: string }>(a.page, "POST", `/api/agents/${annSmarty.id}/keys`, { name: "hand-over proof" });
    // Ann's agent, with its own key and no person's cookies, gives Bea's main agent a task.
    const give = async (title: string) => {
      const response = await request.fetch(`/api/companies/${company.id}/issues`, { method: "POST", failOnStatusCode: false,
        data: { title, status: "todo", assigneeAgentId: beaSmarty.id }, headers: { Authorization: `Bearer ${key.token}` } });
      return { status: response.status(), body: await response.json() as { id: string; identifier: string; status: string; error?: string } };
    };

    // Bea opens her own main agent's page: "Start at once" is the default.
    await b.page.goto(`/${company.issuePrefix}/agents/${beaSmarty.id}/instructions`);
    const choice = b.page.getByRole("combobox", { name: CHOICE });
    await expect(choice).toHaveText("Start at once", { timeout: 45_000 });
    await b.page.screenshot({ path: path.join(OUT_DIR, "control.png") });

    // The task starts for Ann, and its page and its activity say who handed it over and when.
    const started = await give("Book the harbour room");
    expect(started.status).toBe(201);
    expect(await ok(b.page, "GET", `/api/issues/${started.body.id}`)).toMatchObject({ responsibleUserId: annId, handedOverByUserId: annId, handedOverByAgentId: annSmarty.id });
    await b.page.goto(`/${company.issuePrefix}/issues/${started.body.identifier}`);
    // On the page as it opens, with nothing to click.
    const line = b.page.getByTestId("issue-handed-over");
    await expect(line).toHaveText(/^Handed over by Ann's Smarty for Ann Archer on .*\d{4}.*\d:\d{2}/, { timeout: 45_000 });
    await b.page.screenshot({ path: path.join(OUT_DIR, "task-page.png") });
    await b.page.goto(`/${company.issuePrefix}/activity`);
    await expect(b.page.getByRole("main")).toContainText(/Ann's Smarty\s*handed over\s*TES-1 · Book the harbour room/, { timeout: 45_000 });
    await b.page.screenshot({ path: path.join(OUT_DIR, "activity.png") });

    // Bea chooses to refuse. The next one is refused, with her name; the task that already started stays as it is.
    await b.page.goto(`/${company.issuePrefix}/agents/${beaSmarty.id}/instructions`);
    await choice.click();
    await b.page.getByRole("option", { name: "Don't take it" }).click();
    await expect(choice).toHaveText("Don't take it", { timeout: 20_000 });
    await expect.poll(async () => (await ok<{ handover: string }>(b.page, "GET", `/api/companies/${company.id}/primary-agent/me`)).handover).toBe("no");
    const refused = await give("Book it again");
    expect(refused.status).toBe(403);
    expect(refused.body.error).toContain("Bea Burns's");
    expect(await ok(b.page, "GET", `/api/issues/${started.body.id}`)).toMatchObject({ assigneeAgentId: beaSmarty.id, responsibleUserId: annId });

    // Ann, the instance admin, may read Bea's choice but has no control for it on Bea's agent, and no route to set it.
    expect(await ok(a.page, "GET", `/api/companies/${company.id}/primary-agents/${encodeURIComponent(beaId)}/handover`)).toMatchObject({ handover: "no" });
    expect((await call(a.page, "PUT", `/api/companies/${company.id}/primary-agents/${encodeURIComponent(beaId)}/handover`, { handover: "start" })).status).toBe(404);
    await a.page.goto(`/${company.issuePrefix}/agents/${beaSmarty.id}/instructions`);
    await expect(a.page.getByRole("heading", { name: "Bea's Smarty" })).toBeVisible({ timeout: 45_000 });
    await expect(a.page.getByRole("combobox", { name: CHOICE })).toHaveCount(0);
  } finally {
    await a.context.close();
    await b.context.close();
  }
});
