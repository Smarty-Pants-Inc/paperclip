import fs from "node:fs";
import { createRequire } from "node:module";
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
  const page = await context.newPage();
  // Keep interception on: removing the last route can strand a concurrent session read.
  await page.route("**/keep-interception-on", route => route.continue());
  return { context, page };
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

// Keep assertion output independent of the URL, even when multiple checks fail on an older page.
async function checkNotice(page: Page, step: string, reason: string) {
  const notice = page.getByTestId("invite-primary-agent-not-set").filter({ hasText: reason });
  const visible = await notice.waitFor({ state: "visible", timeout: 90_000 }).then(() => true, () => false);
  expect.soft(visible, step + ": " + reason).toBe(true);
  expect.soft(await page.getByText(/becomes your main agent/).count(), step + ": no new promise").toBe(0);
}

const workspaceNav = (page: Page) => page.getByRole("navigation", { name: "Workspace navigation" });

test("a person's agent, named in their invite, is their primary agent when they first sign in", async ({ browser }) => {
  test.setTimeout(240_000);
  const a = await filmedPage(browser, "1-ann");
  const b = await filmedPage(browser, "2-bea");
  const c = await filmedPage(browser, "3-cid");
  const returning = await filmedPage(browser, "4-bea-returning");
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
    const hire = (name: string, companyId = company.id) => ok<{ id: string; name: string }>(a.page, "POST", `/api/companies/${companyId}/agents`, {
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
    const consent = (await told.innerText()).includes("After that, only an instance admin can change it.");
    expect.soft(consent, "Explain who can change the assignment").toBe(true);
    await expect(b.page.getByText("and make Bea's assistant your main agent there")).toBeVisible();
    // Her click never reaches the server. While the read is in flight she must
    // still be able to retry, with the consequences of that click beside it.
    const button = b.page.getByRole("button", { name: "Accept invite" });
    const panel = button.locator("..");
    await b.page.route("**/invites/*/accept", route => route.abort("connectionreset"), { times: 1 });
    let release!: () => void;
    const hold = new Promise<void>(resolve => { release = resolve; });
    await b.page.route("**/api/invites/*", async route => { await hold; await route.continue(); }, { times: 1 });
    const checking = b.page.waitForRequest("**/api/invites/*");
    const checked = b.page.waitForResponse("**/api/invites/*", { timeout: 45_000 });
    await button.click();
    await checking;
    try {
      const ready = await button.waitFor({ state: "visible", timeout: 15_000 }).then(() => button.isEnabled(), () => false);
      expect.soft(ready, "Retry does not wait for the read").toBe(true);
      const uncertain = await b.page.locator("section").last().innerText();
      expect.soft(uncertain, "Explain the uncertain result and the retry").toMatch(/could not check[\s\S]*Bea's assistant[\s\S]*main agent[\s\S]*only an instance admin/i);
    } finally { release(); }
    expect((await checked).status()).toBe(200);
    await expect(button).toBeEnabled();
    const offer = panel.getByText(/When you accept, Bea's assistant becomes your main agent.*only an instance admin/);
    expect.soft(await offer.waitFor({ state: "visible", timeout: 15_000 }).then(() => true, () => false), "Offer beside retry after a fresh read").toBe(true);
    await button.click();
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
    await c.page.reload();
    await checkNotice(c.page, "Reload", "was already another person's primary agent");
    await c.page.getByRole("link", { name: "Open Paperclip" }).click();
    await expect(c.page).not.toHaveURL(/\/invite\//, { timeout: 45_000 });
    expect(await ok(c.page, "GET", `/api/companies/${company.id}/primary-agent/me`)).toMatchObject({ primaryAgentId: null });

    // In another company Cid has the link open twice. Lose the first response *after*
    // the real server committed. Both the re-read and a second click must recover it.
    const other = await ok<{ id: string }>(a.page, "POST", "/api/companies", { name: `TEST return ${runId}` });
    await hire("Other company admin", other.id);
    const taken = await hire("Another assistant for Cid", other.id);
    const make = (id: string, primaryAgentId?: string) => ok<{ id: string; token: string; invitePath: string }>(
      a.page, "POST", `/api/companies/${id}/invites`, { allowedJoinTypes: "human", humanRole: "operator", primaryAgentId });
    const lost = await make(other.id, taken.id);
    const second = await c.context.newPage();
    for (const tab of [c.page, second]) {
      await tab.goto(lost.invitePath);
      await expect(tab.getByRole("button", { name: "Accept invite" })).toBeVisible({ timeout: 45_000 });
    }
    await ok(a.page, "PUT", `/api/companies/${other.id}/primary-agents/${annId}`, { primaryAgentId: taken.id });
    let committedStatus = 0;
    await c.page.route("**/invites/*/accept", async route => {
      try { committedStatus = (await route.fetch()).status(); }
      finally { await route.abort("connectionreset"); }
    }, { times: 1 });
    // Use each tab in the foreground. A hidden tab can pause query retries.
    // Check the actual re-read too, separately from the rendered message.
    await c.page.bringToFront();
    const dropped = c.page.waitForEvent("requestfailed", r => r.url().endsWith("/accept"));
    const reread = c.page.waitForResponse("**/api/invites/*", { timeout: 90_000 });
    await accept.click();
    await dropped;
    expect(committedStatus).toBe(202);
    const recovered = await reread;
    expect(recovered.status()).toBe(200);
    expect((await recovered.json()).primaryAgentDecision?.code).toBe("primary_agent_taken");
    await checkNotice(c.page, "Lost answer", "was already another person's primary agent");
    await second.bringToFront();
    await second.getByRole("button", { name: "Accept invite" }).click();
    await checkNotice(second, "Second click", "was already another person's primary agent");
    await second.close();

    // Bea's direct request is pending from an interrupted acceptance. Approval is not her consent.
    const free = await hire("Bea's second assistant", other.id);
    const pending = await make(other.id, free.id);
    const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
    const sql = createRequire(path.resolve("packages/db/package.json"))("postgres")(config.database.connectionString, { max: 1 });
    try {
      await sql`update invites set accepted_at = now() where id = ${pending.id}`;
      const [join] = await sql`insert into join_requests (company_id, invite_id, request_type, requesting_user_id, request_ip)
        values (${other.id}, ${pending.id}, 'human', ${beaId}, '127.0.0.1') returning id`;
      await ok(a.page, "POST", `/api/companies/${other.id}/join-requests/${join.id}/approve`, {});
    } finally { await sql.end(); }
    await b.page.goto(pending.invitePath);
    await expect(told).toContainText(free.name);
    // Lose the reply to a successful finish. The read must replace the error with the result.
    let finished = 0;
    await b.page.route("**/invites/*/accept", async route => {
      try { finished = (await route.fetch()).status(); }
      finally { await route.abort("connectionreset"); }
    }, { times: 1 });
    await b.page.getByRole("button", { name: "Finish invite" }).click();
    const open = b.page.getByRole("button", { name: "Open organization" });
    await expect(open).toBeVisible();
    expect(finished).toBe(202);
    const result = await open.locator("..").innerText();
    expect.soft(result, "Say the assignment succeeded").toContain("This invite set your main agent");
    expect.soft(result, "No stale error after success").not.toMatch(/temporarily unavailable|failed to fetch/i);
    await b.page.unroute("**/invites/*/accept");
    await open.click();
    await expect(b.page).not.toHaveURL(/\/invite\//, { timeout: 45_000 });
    expect(await ok(b.page, "GET", `/api/companies/${other.id}/primary-agent/me`)).toMatchObject({ primaryAgentId: free.id });

    // Sign in on a used plain link: no agent decision to keep the person here.
    const plainCompany = await ok<{ id: string }>(a.page, "POST", "/api/companies", { name: `TEST plain ${runId}` });
    const plain = await make(plainCompany.id);
    // Lose both the first plain accept and the ensuing read. The link is still valid.
    let attempted = false;
    await b.page.route("**/invites/*/accept", route => {
      attempted = true;
      return route.abort("connectionreset");
    }, { times: 1 });
    await b.page.route("**/api/invites/*", route => attempted ? route.abort("connectionreset") : route.continue());
    const failed = b.page.waitForEvent("requestfailed", r => attempted && r.method() === "GET" && r.url().includes("/api/invites/"));
    await b.page.goto(plain.invitePath);
    await failed;
    await expect(button.or(b.page.getByTestId("invite-error"))).toBeVisible({ timeout: 60_000 });
    expect(await button.isVisible(), "A failed read is not an expired invite").toBe(true);
    const retried = b.page.waitForResponse(r => r.request().method() === "POST" && r.url().endsWith("/accept"));
    await button.click();
    expect((await retried).status()).toBe(202);
    await b.page.unroute("**/api/invites/*");
    await expect(b.page).not.toHaveURL(/\/invite\//, { timeout: 45_000 });

    // The old request is reused. After a lost plain rejoin answer, only the list
    // of organizations tells Bea that she got back in.
    const { members } = await ok<{ members: Array<{ id: string; principalId: string }> }>(a.page, "GET", `/api/companies/${other.id}/members`);
    const memberId = members.find(m => m.principalId === beaId)!.id;
    const archive = () => ok(a.page, "POST", `/api/companies/${other.id}/members/${memberId}/archive`, {});
    await archive();
    const rejoin = await make(other.id);
    let rejoined = 0;
    await b.page.route("**/invites/*/accept", async route => {
      try { rejoined = (await route.fetch()).status(); }
      finally { await route.abort("connectionreset"); }
    }, { times: 1 });
    const afterRejoin = b.page.waitForResponse(r =>
      rejoined !== 0 && r.url().endsWith(`/api/invites/${rejoin.token}`) && r.ok(), { timeout: 90_000 });
    await b.page.goto(rejoin.invitePath);
    const summary = await (await afterRejoin).json();
    expect(rejoined).toBe(202);
    expect(summary.joinRequestStatus).toBe("approved");
    expect(summary.canReplayHumanInvite).toBe(false);
    await expect(open, "A lost plain rejoin response must not send a member back to an admin").toBeVisible();
    await expect(open.locator("..").getByRole("alert")).toHaveCount(0);
    await archive();

    // Archived again, she cannot use this second link to restore access.
    // Keep the read-only checks last. All four browsers share the server's
    // invite request budget. The page honors Retry-After on a rate-limited read.
    await b.page.goto(rejoin.invitePath);
    const used = b.page.getByText(/invite has already been used.*admin/i);
    await expect(used.or(button)).toBeVisible({ timeout: 90_000 });
    expect.soft(await used.isVisible(), "Explain that an admin can send a new invite").toBe(true);
    expect.soft(await button.count(), "Do not promise access through a used link").toBe(0);

    // Bea is already a member. Even an unused invite must not promise her another agent.
    const next = await hire("Another assistant");
    const unused = await ok<{ invitePath: string }>(a.page, "POST", `/api/companies/${company.id}/invites`, {
      allowedJoinTypes: "human", humanRole: "operator", primaryAgentId: next.id,
    });
    await b.page.goto(unused.invitePath);
    await expect(b.page.getByRole("heading", { name: "Already in this organization" })).toBeVisible({ timeout: 90_000 });
    await expect(told).toHaveCount(0);
    await expect(b.page.getByRole("button", { name: "Open organization" })).toBeVisible();

    // The admin changes Bea's original assignment. Its history must not contradict itself.
    await ok(a.page, "PUT", `/api/companies/${company.id}/primary-agents/${beaId}`, { primaryAgentId: next.id });
    await b.page.goto(invite.invitePath);
    await checkNotice(b.page, "Assignment ended", "That assignment ended");
    await expect(b.page.getByText(/did not set your main agent/i)).toHaveCount(0);

    await returning.page.goto(plain.invitePath);
    await returning.page.getByRole("button", { name: "I already have an account" }).click({ timeout: 90_000 });
    await returning.page.getByLabel("Email").fill(bea.email);
    await returning.page.getByLabel("Password").fill(bea.password);
    await returning.page.getByRole("button", { name: "Sign in and continue" }).click();
    await expect(returning.page).not.toHaveURL(/\/invite\//, { timeout: 90_000 });
  } catch (error) {
    throw withoutTokens(error);
  } finally {
    await a.context.close();
    await b.context.close();
    await c.context.close();
    await returning.context.close();
  }
});
