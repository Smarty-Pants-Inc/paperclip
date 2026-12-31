import fs from "node:fs";
import path from "node:path";
import { test as base, expect, type Browser, type BrowserContext, type Page } from "@playwright/test";

// With `navigation.advanced` hidden, an agent's ten pages are one, and the list of agents is search, list, status and
// chart. Two made-up people on a throwaway authenticated server: Ann signs up first and claims it (owner and instance
// admin), Bea joins her company as an ordinary member. Each one's browser is filmed.

const VIDEO_DIR = path.resolve("test-results/agent-one-page/videos");
const runId = Date.now();
const ann = { name: "Ann Archer", email: `ann-${runId}@example.test`, password: "one-page-ann-password" };
const bea = { name: "Bea Burns", email: `bea-${runId}@example.test`, password: "one-page-bea-password" };

async function filmedPage(browser: Browser, who: string): Promise<{ context: BrowserContext; page: Page }> {
  const dir = path.join(VIDEO_DIR, who);
  fs.mkdirSync(dir, { recursive: true });
  const context = await browser.newContext({ viewport: { width: 1280, height: 860 }, recordVideo: { dir, size: { width: 1280, height: 860 } } });
  return { context, page: await context.newPage() };
}

/** The person's own browser calls the product's API, as the app does. A failure names the route and status only:
 * an invite's URL carries a throwaway token. */
async function ok<T = unknown>(page: Page, method: string, url: string, data?: unknown) {
  const result = await page.evaluate(async ({ method, url, data }) => {
    const response = await fetch(url, {
      method, credentials: "include",
      headers: data === undefined ? undefined : { "Content-Type": "application/json" },
      body: data === undefined ? undefined : JSON.stringify(data),
    });
    return { status: response.status, text: await response.text() };
  }, { method, url, data });
  if (result.status >= 300) throw new Error(`${method} ${url.replace(/\/invites\/[^/]+/, "/invites/<token>")} answered ${result.status}`);
  return (result.text ? JSON.parse(result.text) : null) as T;
}

async function signUp(page: Page, person: typeof ann) {
  await page.goto("/auth");
  await page.getByRole("button", { name: "Create one" }).click();
  await page.getByLabel("Name").fill(person.name);
  await page.getByLabel("Email").fill(person.email);
  await page.getByLabel("Password").fill(person.password);
  await page.getByRole("button", { name: "Create Account" }).click();
  await expect(page).not.toHaveURL(/\/auth/, { timeout: 30_000 });
}

const main = (page: Page) => page.getByRole("main");
const pagesList = (page: Page) => page.locator('[data-slot="contextual-sidebar-nav"]');
const door = (page: Page) => main(page).getByRole("link", { name: /^Advanced/ });

async function openActions(page: Page, agentName: string) {
  await main(page).getByRole("button", { name: `Open actions for ${agentName}` }).click();
  return page.locator('[data-radix-popper-content-wrapper]');
}

async function createTeam(a: { page: Page }, b: { page: Page }) {
  await signUp(a.page, ann);
  await ok(a.page, "POST", "/api/bootstrap/claim", {});
  const company = await ok<{ id: string; issuePrefix: string }>(a.page, "POST", "/api/companies", { name: `TEST one page ${runId}` });
  await ok(a.page, "PATCH", "/api/instance/settings/experimental", { enableAgentChat: true, enableClassicTaskInterface: false });
  const agent = (name: string, extra: Record<string, unknown> = {}, exit = 0) =>
    ok<{ id: string; name: string }>(a.page, "POST", `/api/companies/${company.id}/agents`, {
      name, adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", `process.exit(${exit})`], graceSec: 1 },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } }, ...extra,
    });
  const annSmarty = await agent("Ann's helper");

  const invite = await ok<{ token: string }>(a.page, "POST", `/api/companies/${company.id}/invites`, { allowedJoinTypes: "human", humanRole: "operator" });
  await signUp(b.page, bea);
  await ok(b.page, "POST", `/api/invites/${invite.token}/accept`, { requestType: "human" });
  const beaId = (await ok<{ user: { id: string } }>(b.page, "GET", "/api/auth/get-session")).user.id;
  const beaSmarty = await agent("Bea's helper", { reportsTo: annSmarty.id });
  await ok(a.page, "PUT", `/api/companies/${company.id}/primary-agents/${encodeURIComponent(beaId)}`, { primaryAgentId: beaSmarty.id });
  return { a, b, company, agent, annSmarty, beaSmarty };
}

// Claim the server once. Either case can run on its own, with its own agent.
const test = base.extend<{}, { team: Awaited<ReturnType<typeof createTeam>> }>({
  team: [async ({ browser }, use) => {
    const a = await filmedPage(browser, "1-ann");
    const b = await filmedPage(browser, "2-bea");
    try {
      await use(await createTeam(a, b));
    } finally {
      await a.context.close();
      await b.context.close();
    }
  }, { scope: "worker" }],
});

test("an agent has one page, and what administrators need sits behind Advanced",
  async ({ team }) => {
    const { a, b, company, agent, annSmarty, beaSmarty } = team;
    const scout = await agent("Scout", { title: "Research", reportsTo: annSmarty.id });
    await ok(a.page, "POST", `/api/companies/${company.id}/issues`, { title: "Compare the three hosting offers", assigneeAgentId: scout.id, status: "todo" });
    type Run = { id: string; finishedAt: string | null };
    let run: Run | undefined;
    await expect.poll(async () => {
      run = (await ok<Run[]>(a.page, "GET", `/api/companies/${company.id}/heartbeat-runs?agentId=${scout.id}&limit=20`)).find(row => row.finishedAt);
      return Boolean(run);
    }, { timeout: 60_000 }).toBe(true);
    const prefix = company.issuePrefix;
    const agentUrl = (id: string, rest = "") => `/${prefix}/agents/${id}${rest}`;

    // An ordinary member on an ordinary agent: who it is, Message, New task, who it reports to, its recent tasks.
    await b.page.goto(agentUrl(scout.id));
    await expect(main(b.page).getByRole("heading", { name: "Scout" })).toBeVisible({ timeout: 45_000 });
    await expect(main(b.page).getByRole("button", { name: "Message Scout" })).toBeVisible();
    await expect(main(b.page).getByRole("button", { name: "New task" })).toBeVisible();
    await expect(main(b.page).getByRole("region", { name: "Reports to" })).toContainText("Ann's helper");
    await expect(main(b.page).getByRole("region", { name: "Recent tasks" })).toContainText("Compare the three hosting offers");
    await expect(pagesList(b.page)).toHaveCount(0);
    await expect(door(b.page)).toHaveCount(0);
    for (const tile of ["Events this week", "Month to date", "Budget used", "Explore skills"]) {
      await expect(main(b.page).getByText(tile)).toHaveCount(0);
    }

    // The member pauses and resumes it from the menu, which holds nothing that is behind "Advanced".
    let menu = await openActions(b.page, "Scout");
    for (const gone of ["Run now", "Duplicate agent", "Agent history", "Terminate"]) {
      await expect(menu.getByRole("button", { name: gone })).toHaveCount(0);
    }
    await menu.getByRole("button", { name: "Pause" }).click();
    await expect.poll(async () => (await ok<{ status: string }>(b.page, "GET", `/api/agents/${scout.id}`)).status).toBe("paused");
    await expect(main(b.page).getByRole("status").filter({ hasText: "Paused" }).first()).toBeAttached();
    await expect(main(b.page).locator(".agent-pause-status[data-visible=true]")).toBeVisible({ timeout: 20_000 });
    menu = await openActions(b.page, "Scout");
    await menu.getByRole("button", { name: "Resume" }).click();
    await expect.poll(async () => (await ok<{ status: string }>(b.page, "GET", `/api/agents/${scout.id}`)).status).not.toBe("paused");
    await expect(main(b.page).locator(".agent-pause-status[data-visible=true]")).toHaveCount(0, { timeout: 20_000 });

    // Another person's main agent: nothing to edit and no door.
    await b.page.goto(agentUrl(annSmarty.id));
    await expect(main(b.page).getByRole("heading", { name: "Ann's helper" })).toBeVisible({ timeout: 45_000 });
    await expect(main(b.page).getByRole("button", { name: "Edit", exact: true })).toHaveCount(0);
    await expect(door(b.page)).toHaveCount(0);

    // One's own main agent: "Edit" holds its name, its picture and the switch for the SMARTIES list, and no door.
    await b.page.goto(agentUrl(beaSmarty.id));
    await main(b.page).getByRole("button", { name: "Edit", exact: true }).click();
    const sheet = b.page.getByRole("dialog");
    await expect(sheet.getByText(/name is fixed\./)).toBeVisible();
    const listed = sheet.getByRole("switch", { name: /in SMARTIES$/ });
    await listed.click();
    await expect(listed).toHaveAttribute("aria-checked", "false", { timeout: 20_000 });
    await b.page.keyboard.press("Escape");
    await expect(door(b.page)).toHaveCount(0);

    // The administrator has the door, and behind it today's pages with the actions that left the menu.
    await a.page.goto(agentUrl(scout.id));
    await expect(door(a.page)).toBeVisible({ timeout: 45_000 });
    await door(a.page).click();
    await expect(a.page).toHaveURL(/\/agents\/scout\/runtime$/);
    for (const name of ["Overview", "Identity", "Harness / Runtime", "Secrets & variables", "Permissions / Trust", "Advanced",
      "Skills", "Tools", "Channels", "API Keys", "Agent history", "Activity", "Runs", "Costs", "Budgets"]) {
      await expect(pagesList(a.page).getByRole("link", { name, exact: true })).toBeVisible();
    }
    menu = await openActions(a.page, "Scout");
    for (const action of ["Run now", "Pause", "Duplicate agent", "Terminate"]) {
      await expect(menu.getByRole("button", { name: action })).toBeVisible();
    }
    await a.page.keyboard.press("Escape");

    // Old addresses still open, also for the member.
    for (const [tab, heading] of [["dashboard", "Scout"], ["configuration", "Harness / Runtime"], ["runs", "Runs"], ["budget", "Scout"], ["revisions", "Agent history"]] as const) {
      await b.page.goto(agentUrl("scout", `/${tab}`));
      await expect(main(b.page).getByRole("heading", { name: heading }).first()).toBeVisible({ timeout: 45_000 });
    }

    // A link to a run, as an agent writes it, opens that run, with no list of runs or pages beside it.
    await b.page.goto(`/agents/${scout.id}/runs/${run!.id}`);
    await expect(main(b.page).getByRole("button", { name: /Inspect run/ })).toBeVisible({ timeout: 45_000 });
    await expect(main(b.page).locator(`a[href$="/runs/${run!.id}"]`)).toHaveCount(0);
    await expect(pagesList(b.page)).toHaveCount(0);

    // The list: search, list, status and chart.
    await b.page.goto(`/${prefix}/agents/all`);
    const roster = b.page.getByRole("table", { name: "Agent roster" });
    await expect(roster).toContainText("Scout", { timeout: 45_000 });
    await expect(b.page.getByRole("textbox", { name: "Search agents" }).or(b.page.getByRole("searchbox", { name: "Search agents" }))).toBeVisible();
    await expect(b.page.getByRole("button", { name: "Org chart view" })).toBeVisible();
    await expect(roster.getByRole("columnheader", { name: "Status" })).toBeVisible();
    for (const column of ["Harness", "Default model", "Connection", "Created by"]) {
      await expect(roster.getByRole("columnheader", { name: column })).toHaveCount(0);
    }
    await expect(roster.getByRole("checkbox")).toHaveCount(0);
    for (const control of ["New Agent", "Filter agents", "Columns"]) {
      await expect(b.page.getByRole("button", { name: control })).toHaveCount(0);
    }
  },
);

function trackRenames(page: Page, agentId: string) {
  const saves: string[] = [];
  page.on("request", request => {
    if (request.method() === "PATCH" && new URL(request.url()).pathname.endsWith(`/agents/${agentId}`)) {
      saves.push(request.postDataJSON().name);
    }
  });
  return saves;
}

test("a member renames an agent in Edit and sees the new name after reload", async ({ team }) => {
  const { b: { page }, company, agent, annSmarty } = team;
  const writer = await agent("Writer", { reportsTo: annSmarty.id });
  await page.goto(`/${company.issuePrefix}/agents/${writer.id}`);
  const field = page.getByRole("dialog").getByRole("textbox", { name: "Name", exact: true });
  const edit = main(page).getByRole("button", { name: "Edit", exact: true });
  const saves = trackRenames(page, writer.id);

  await edit.click();
  await expect(field).toHaveValue("Writer");
  await field.press("Enter");
  await field.fill("   ");
  await field.press("Tab");
  await expect(field).toHaveValue("Writer");

  await field.fill("Editor");
  await field.press("Enter");
  await expect(page).toHaveURL(/\/agents\/editor\/overview$/);
  await page.reload();
  await expect(main(page).getByRole("heading", { name: "Editor", exact: true })).toBeVisible();

  await edit.click();
  await expect(field).toHaveValue("Editor");
  await field.fill("Publisher");
  await field.press("Tab");
  await expect(page).toHaveURL(/\/agents\/publisher\/overview$/);
  await page.reload();
  await expect(main(page).getByRole("heading", { name: "Publisher", exact: true })).toBeVisible();
  expect(saves).toEqual(["Editor", "Publisher"]);
});

test("a member discards a name with Escape and closing Edit later does not save it", async ({ team }) => {
  const { b: { page }, company, agent, annSmarty } = team;
  const untouched = await agent("Untouched", { reportsTo: annSmarty.id });
  await page.goto(`/${company.issuePrefix}/agents/${untouched.id}`);
  const saves = trackRenames(page, untouched.id);
  const heading = main(page).getByRole("heading", { name: "Untouched", exact: true });
  const edit = main(page).getByRole("button", { name: "Edit", exact: true });
  const sheet = page.getByRole("dialog");
  const field = sheet.getByRole("textbox", { name: "Name", exact: true });

  await edit.click();
  await expect(field).toHaveValue("Untouched");
  await field.fill("Half a na");
  await field.press("Escape");
  await expect(sheet).toBeHidden();
  await expect(heading).toBeVisible();
  expect(saves).toEqual([]);

  await edit.click();
  await expect(field).toBeFocused();
  const reopenedName = await field.inputValue();
  await sheet.getByRole("button", { name: "Close", exact: true }).click();
  await expect(sheet).toBeHidden();
  expect({ reopenedName, saves }).toEqual({ reopenedName: "Untouched", saves: [] });
  await expect(heading).toBeVisible();
  await page.reload();
  await expect(heading).toBeVisible();
  await expect(page).toHaveURL(/\/agents\/untouched\/overview$/);
  expect(saves).toEqual([]);
});
