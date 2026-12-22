import fs from "node:fs";
import path from "node:path";
import { test, expect, type Browser, type BrowserContext, type Page } from "@playwright/test";

// A person's agent becomes their primary agent at their first sign-in, with no one else's click.
// Three made-up people on a throwaway authenticated server: Ann signs up first and claims the instance (so she is its
// instance admin), makes a TEST company, hires "Bea's assistant" and invites Bea with an invite that names it. Bea opens
// the invite link, is told which agent becomes hers, creates her account, accepts, and lands with that agent as her own.
// Cid's agent goes to someone else before he accepts: he joins, and the page tells him that it was not set, and why.
// Each person's browser is filmed.

const VIDEO_DIR = path.resolve("test-results/invite-binds-primary/videos");
const runId = Date.now();
const ann = { name: "Ann Archer", email: `ann-${runId}@example.test`, password: "invite-binds-ann-password" };
const cid = { name: "Cid Cole", email: `cid-${runId}@example.test`, password: "invite-binds-cid-password" };
const bea = { name: "Bea Burns", email: `bea-${runId}@example.test`, password: "invite-binds-bea-password" };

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

/** A call that must succeed. Its failure names the route and the status only: these bodies carry throwaway tokens. */
async function ok<T = unknown>(page: Page, method: string, url: string, data?: unknown) {
  const result = await call<T>(page, method, url, data);
  if (result.status >= 300) throw new Error(`${method} ${url.replace(/\/invites\/[^/]+/, "/invites/<token>")} answered ${result.status}`);
  return result.body;
}

/** Playwright prints the page's address in its errors, and an invite's address carries its token: the same error without any token. */
function withoutTokens(error: unknown): Error {
  const clean = (text: string) => text.replace(/pcp_[A-Za-z0-9_-]+/g, "<token>");
  const result = new Error(clean(error instanceof Error ? error.message : String(error)));
  if (error instanceof Error && error.stack) result.stack = clean(error.stack);
  return result;
}

const workspaceNav = (page: Page) => page.getByRole("navigation", { name: "Workspace navigation" });

test("a person's agent, named in their invite, is their primary agent when they first sign in", async ({ browser }) => {
  test.setTimeout(240_000);
  const a = await filmedPage(browser, "1-ann");
  const b = await filmedPage(browser, "2-bea");
  const c = await filmedPage(browser, "3-cid");
  try {
    // Ann signs up on the auth page and claims the new server: she is its instance admin.
    await a.page.goto("/auth");
    await a.page.getByRole("button", { name: "Create one" }).click();
    await a.page.getByLabel("Name").fill(ann.name);
    await a.page.getByLabel("Email").fill(ann.email);
    await a.page.getByLabel("Password").fill(ann.password);
    await a.page.getByRole("button", { name: "Create Account" }).click();
    await expect(a.page).not.toHaveURL(/\/auth/, { timeout: 30_000 });
    await ok(a.page, "POST", "/api/bootstrap/claim", {});
    const company = await ok<{ id: string; issuePrefix: string }>(a.page, "POST", `/api/companies`, { name: `TEST invite binds ${runId}` });
    await ok(a.page, "PATCH", "/api/instance/settings/experimental", { enableAgentChat: true, enableClassicTaskInterface: false });
    const hire = (name: string) => ok<{ id: string; name: string }>(a.page, "POST", `/api/companies/${company.id}/agents`, {
      name, adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", "process.exit(0)"], graceSec: 1 },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
    });
    // Ann's own first hire is hers; the next one she hires for Bea.
    const annAgent = await hire("Ann's assistant");
    expect(await ok(a.page, "GET", `/api/companies/${company.id}/primary-agent/me`)).toMatchObject({ primaryAgentId: annAgent.id });
    const beaAgent = await hire("Bea's assistant");
    const invite = await ok<{ id: string; token: string; invitePath: string }>(a.page, "POST", `/api/companies/${company.id}/invites`, {
      allowedJoinTypes: "human", humanRole: "operator", primaryAgentId: beaAgent.id,
    });

    // Bea opens her invite link. Before anything else, the page tells her which agent becomes her main agent.
    await b.page.goto(invite.invitePath);
    await expect(b.page.getByRole("heading", { name: "Create your account" })).toBeVisible({ timeout: 45_000 });
    const told = b.page.getByTestId("invite-primary-agent");
    await expect(told).toContainText("When you accept, Bea's assistant becomes your main agent");
    // She creates her account on the invite page. The page does not accept for her: it waits for her own click.
    await b.page.getByLabel("Name").fill(bea.name);
    await b.page.getByLabel("Email").fill(bea.email);
    await b.page.getByLabel("Password").fill(bea.password);
    await b.page.getByRole("button", { name: "Create account and continue" }).click();
    await expect(b.page.getByRole("heading", { name: "Accept organization invite" })).toBeVisible({ timeout: 45_000 });
    await expect(told).toContainText("Bea's assistant");
    await expect(b.page.getByText("and make Bea's assistant your main agent there")).toBeVisible();
    await b.page.getByRole("button", { name: "Accept invite" }).click();
    await expect(b.page).not.toHaveURL(/\/invite\//, { timeout: 45_000 });

    // Her agent is hers: the server says so, and her sidebar shows it as her own, not as another person's.
    const mine = await ok<{ primaryAgentId: string | null; initialized: boolean }>(b.page, "GET", `/api/companies/${company.id}/primary-agent/me`);
    expect(mine).toMatchObject({ primaryAgentId: beaAgent.id, initialized: true });
    await b.page.goto(`/${company.issuePrefix}/dashboard`);
    await expect(workspaceNav(b.page).getByRole("link", { name: "Bea's assistant" })).toBeVisible({ timeout: 45_000 });

    // The record names Bea and the invite (Ann reads the company's activity).
    type Activity = { action: string; actorType: string; actorId: string; details: Record<string, unknown> | null };
    const beaId = (await ok<{ user: { id: string } }>(b.page, "GET", "/api/auth/get-session")).user.id;
    const rows = await ok<Activity[]>(a.page, "GET", `/api/companies/${company.id}/activity?entityType=user_preference&entityId=${encodeURIComponent(beaId)}`);
    const bound = rows.find(row => row.action === "primary_agent.bound_from_invite");
    expect(bound).toMatchObject({ actorType: "user", actorId: beaId, details: { inviteId: invite.id } });

    // Ann still has her own; nobody else clicked anything for Bea.
    expect(await ok(a.page, "GET", `/api/companies/${company.id}/primary-agent/me`)).toMatchObject({ primaryAgentId: annAgent.id });
    await a.page.goto(`/${company.issuePrefix}/dashboard`);
    await expect(workspaceNav(a.page).getByRole("link", { name: "Ann's assistant" })).toBeVisible({ timeout: 45_000 });

    // Cid's invite names his agent. He opens it and is told so; then Ann makes that agent her own, before he accepts.
    const cidAgent = await hire("Cid's assistant");
    const toCid = await ok<{ invitePath: string }>(a.page, "POST", `/api/companies/${company.id}/invites`, {
      allowedJoinTypes: "human", humanRole: "operator", primaryAgentId: cidAgent.id,
    });
    await c.page.goto(toCid.invitePath);
    await expect(c.page.getByTestId("invite-primary-agent")).toContainText("Cid's assistant becomes your main agent", { timeout: 45_000 });
    const annId = (await ok<{ user: { id: string } }>(a.page, "GET", "/api/auth/get-session")).user.id;
    await ok(a.page, "PUT", `/api/companies/${company.id}/primary-agents/${annId}`, { primaryAgentId: cidAgent.id });
    await c.page.getByLabel("Name").fill(cid.name);
    await c.page.getByLabel("Email").fill(cid.email);
    await c.page.getByLabel("Password").fill(cid.password);
    await c.page.getByRole("button", { name: "Create account and continue" }).click();
    const accept = c.page.getByRole("button", { name: "Accept invite" });
    await expect(accept).toBeVisible({ timeout: 45_000 });
    const accepted = c.page.waitForResponse(r => r.request().method() === "POST" && r.url().endsWith("/accept"));
    const refreshed = c.page.waitForResponse(async r =>
      r.url().endsWith("/api/companies?scope=accessible") && r.ok() &&
      (await r.json() as Array<{ id: string }>).some(row => row.id === company.id));
    await accept.click();
    expect((await accepted).status()).toBe(202);
    await refreshed;
    // The page stays even after the membership list refreshes. He goes on only when he chooses to.
    await expect(c.page.getByTestId("invite-primary-agent-not-set")).toContainText("That agent is already another person's primary agent.");
    await expect(c.page.getByRole("heading", { name: "You joined the organization" })).toBeVisible();
    await c.page.getByRole("link", { name: "Open Paperclip" }).click();
    await expect(c.page).not.toHaveURL(/\/invite\//, { timeout: 45_000 });
    expect(await ok(c.page, "GET", `/api/companies/${company.id}/primary-agent/me`)).toMatchObject({ primaryAgentId: null });

    // Bea is already a member. Even an unused invite must not promise her another agent.
    const next = await hire("Another assistant");
    const unused = await ok<{ invitePath: string }>(a.page, "POST", `/api/companies/${company.id}/invites`, {
      allowedJoinTypes: "human", humanRole: "operator", primaryAgentId: next.id,
    });
    await b.page.goto(unused.invitePath);
    await expect(b.page.getByRole("heading", { name: "Already in this organization" })).toBeVisible({ timeout: 45_000 });
    await expect(told).toHaveCount(0);
    await expect(b.page.getByRole("button", { name: "Open organization" })).toBeVisible();
  } catch (error) {
    throw withoutTokens(error);
  } finally {
    await a.context.close();
    await b.context.close();
    await c.context.close();
  }
});
