import fs from "node:fs";
import path from "node:path";
import { test as base, expect, type Browser, type BrowserContext, type BrowserContextOptions, type Page } from "@playwright/test";

// With `navigation.advanced` hidden, an agent's ten pages are one, and the list of agents is search, list, status and
// chart. Three made-up people on a throwaway authenticated server: Ann signs up first and claims it (owner and instance
// admin), Bea joins her company as an ordinary member, and Cid as its admin, who has no say over the server. Each one's
// browser is filmed.

const VIDEO_DIR = path.resolve("test-results/agent-one-page/videos");
const PICTURE_DIR = path.resolve("test-results/agent-one-page/pictures");
const runId = Date.now();
const ann = { name: "Ann Archer", email: `ann-${runId}@example.test`, password: "one-page-ann-password" };
const bea = { name: "Bea Burns", email: `bea-${runId}@example.test`, password: "one-page-bea-password" };
const cid = { name: "Cid Cole", email: `cid-${runId}@example.test`, password: "one-page-cid-password" };

const COMPUTER = { viewport: { width: 1280, height: 860 } };
const PHONE = { viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true };

async function filmedPage(browser: Browser, who: string, options: BrowserContextOptions & typeof COMPUTER = COMPUTER): Promise<{ context: BrowserContext; page: Page }> {
  const dir = path.join(VIDEO_DIR, who);
  fs.mkdirSync(dir, { recursive: true });
  const context = await browser.newContext({ ...options, recordVideo: { dir, size: options.viewport } });
  return { context, page: await context.newPage() };
}

/** The same person, signed in on a phone, too. */
async function onPhone(browser: Browser, person: { context: BrowserContext }, who: string, use: (page: Page) => Promise<void>) {
  const phone = await filmedPage(browser, who, { ...PHONE, storageState: await person.context.storageState() });
  try {
    await use(phone.page);
  } finally {
    await phone.context.close();
  }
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
const editButton = (page: Page) => main(page).getByRole("button", { name: "Edit", exact: true });
const editSheet = (page: Page) => page.getByRole("dialog", { name: "Edit", exact: true });
const nameField = (page: Page) => editSheet(page).getByRole("textbox", { name: "Name", exact: true });
const heading = (page: Page, name: string) => main(page).getByRole("heading", { name, exact: true });
/** The agent's name on the page, also while the open sheet hides the page from a screen reader and so from roles. */
const nameBehindSheet = (page: Page) => page.locator("main h1");
const rosterOf = (page: Page) => page.getByRole("table", { name: "Agent roster" });
const ADVANCED_PAGES = ["Overview", "Identity", "Harness / Runtime", "Secrets & variables", "Permissions / Trust", "Advanced",
  "Skills", "Tools", "Channels", "API Keys", "Agent history", "Activity", "Runs", "Costs", "Budgets"];

/** How far the page, or a list in it, can be pushed sideways. */
const sideways = (page: Page) => page.evaluate(() => Math.max(
  document.documentElement.scrollWidth - window.innerWidth,
  ...[...document.querySelectorAll("main, main div:has(> table)")].map(box => box.scrollWidth - box.clientWidth),
));

async function openActions(page: Page, agentName: string) {
  await main(page).getByRole("button", { name: `Open actions for ${agentName}` }).click();
  return page.locator('[data-radix-popper-content-wrapper]');
}

type Person = { context: BrowserContext; page: Page };
type Run = { id: string; status: string; finishedAt: string | null };

/** Ann adds an agent that runs a small script. */
const hire = (page: Page, company: { id: string }) => (name: string, extra: Record<string, unknown> = {}, script = "process.exit(0)") =>
  ok<{ id: string; name: string }>(page, "POST", `/api/companies/${company.id}/agents`, {
    name, adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", script], graceSec: 1 },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } }, ...extra,
  });

async function createTeam(a: Person, b: Person, c: Person) {
  await signUp(a.page, ann);
  await ok(a.page, "POST", "/api/bootstrap/claim", {});
  const company = await ok<{ id: string; issuePrefix: string }>(a.page, "POST", "/api/companies", { name: `TEST one page ${runId}` });
  await ok(a.page, "PATCH", "/api/instance/settings/experimental", { enableAgentChat: true, enableClassicTaskInterface: false });
  const agent = hire(a.page, company);
  const annSmarty = await agent("Ann's helper");

  /** Someone joins with a role and gets a main agent of their own. */
  const join = async (page: Page, person: typeof ann, humanRole: string) => {
    const invite = await ok<{ token: string }>(a.page, "POST", `/api/companies/${company.id}/invites`, { allowedJoinTypes: "human", humanRole });
    await signUp(page, person);
    await ok(page, "POST", `/api/invites/${invite.token}/accept`, { requestType: "human" });
    const { id } = (await ok<{ user: { id: string } }>(page, "GET", "/api/auth/get-session")).user;
    const smarty = await agent(`${person.name.split(" ")[0]}'s helper`, { reportsTo: annSmarty.id });
    await ok(a.page, "PUT", `/api/companies/${company.id}/primary-agents/${encodeURIComponent(id)}`, { primaryAgentId: smarty.id });
    return smarty;
  };
  const beaSmarty = await join(b.page, bea, "operator");
  const cidSmarty = await join(c.page, cid, "admin");

  return { company, annSmarty, beaSmarty, cidSmarty };
}

/** Gives the agent a task and waits until its run is as far as asked. */
const work = (page: Page, company: { id: string }) => async (worker: { id: string }, title: string, until: (run: Run) => boolean) => {
  await ok(page, "POST", `/api/companies/${company.id}/issues`, { title, assigneeAgentId: worker.id, status: "todo" });
  let run: Run | undefined;
  await expect.poll(async () => {
    run = (await ok<Run[]>(page, "GET", `/api/companies/${company.id}/heartbeat-runs?agentId=${worker.id}&limit=20`)).find(until);
    return Boolean(run);
  }, { timeout: 60_000 }).toBe(true);
  return run!;
};

// Each case can run on its own, with its own agent. A failed case ends its worker, and the server can be claimed only
// once: so the next worker goes on with the same people and organization, kept in the throwaway server's own folder.
const KEPT = path.join(path.dirname(process.env.PAPERCLIP_E2E_SERVER_CONFIG!), "one-page-team.json");
type Kept = Awaited<ReturnType<typeof createTeam>> & { signedIn: Awaited<ReturnType<BrowserContext["storageState"]>>[] };
type Team = Omit<Kept, "signedIn"> & { a: Person; b: Person; c: Person; agent: ReturnType<typeof hire>; putToWork: ReturnType<typeof work> };

const test = base.extend<{}, { team: Team }>({
  team: [async ({ browser }, use) => {
    const kept = fs.existsSync(KEPT) ? JSON.parse(fs.readFileSync(KEPT, "utf8")) as Kept : null;
    const people: Person[] = [];
    for (const [index, who] of ["1-ann", "2-bea", "3-cid"].entries()) {
      people.push(await filmedPage(browser, who, { ...COMPUTER, storageState: kept?.signedIn[index] }));
    }
    const [a, b, c] = people as [Person, Person, Person];
    try {
      if (kept) for (const { page } of people) await page.goto("/");
      const { signedIn, ...team } = kept ?? {
        ...await createTeam(a, b, c), signedIn: await Promise.all(people.map(({ context }) => context.storageState())),
      };
      fs.writeFileSync(KEPT, JSON.stringify({ ...team, signedIn }), { mode: 0o600 });
      await use({ a, b, c, ...team, agent: hire(a.page, team.company), putToWork: work(a.page, team.company) });
    } finally {
      for (const { context } of people) await context.close();
    }
  }, { scope: "worker" }],
});

test("an agent has one page, and what administrators need sits behind Advanced",
  async ({ team }) => {
    const { a, b, company, agent, putToWork, annSmarty, beaSmarty } = team;
    const scout = await agent("Scout", { title: "Research", reportsTo: annSmarty.id });
    const run = await putToWork(scout, "Compare the three hosting offers", row => Boolean(row.finishedAt));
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

    // A tablet held upright has room for the name beside the picture, too.
    for (const width of [768, 900]) {
      await b.page.setViewportSize({ width, height: 1024 });
      await expect.poll(() => nameBehindSheet(b.page).evaluate(name => name.clientWidth > 0 && name.scrollWidth <= name.clientWidth), `the name at ${width}`).toBe(true);
      expect(await sideways(b.page), `sideways at ${width}`).toBeLessThanOrEqual(0);
      await b.page.screenshot({ path: path.join(PICTURE_DIR, `page-${width}.png`) });
    }
    await b.page.setViewportSize(COMPUTER.viewport);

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
    for (const name of ADVANCED_PAGES) {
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
    await b.page.goto(`/agents/${scout.id}/runs/${run.id}`);
    await expect(main(b.page).getByRole("button", { name: /Inspect run/ })).toBeVisible({ timeout: 45_000 });
    await expect(main(b.page).locator(`a[href$="/runs/${run.id}"]`)).toHaveCount(0);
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

test("an organization's admin who isn't the server's has Advanced, and the server lets them change the agent", async ({ team }) => {
  const { c: { page }, company, agent, annSmarty, cidSmarty } = team;
  const access = await ok<{ isInstanceAdmin: boolean }>(page, "GET", "/api/cli-auth/me");
  expect(access.isInstanceAdmin).toBe(false);
  const planner = await agent("Planner", { reportsTo: annSmarty.id });
  await page.goto(`/${company.issuePrefix}/agents/${planner.id}`);

  await expect(door(page)).toBeVisible({ timeout: 45_000 });
  await editButton(page).click();
  await nameField(page).fill("Trip planner");
  await nameField(page).press("Enter");
  await expect(nameBehindSheet(page)).toHaveText("Trip planner");
  expect((await ok<{ name: string }>(page, "GET", `/api/agents/${planner.id}`)).name).toBe("Trip planner");
  await page.keyboard.press("Escape");
  await door(page).click();
  await expect(page).toHaveURL(/\/agents\/trip-planner\/runtime$/);
  await expect(pagesList(page).getByRole("link", { name: "Budgets", exact: true })).toBeVisible();

  // Another person's main agent isn't theirs to change: no way in, and the server says no.
  await page.goto(`/${company.issuePrefix}/agents/${annSmarty.id}`);
  await expect(heading(page, "Ann's helper")).toBeVisible({ timeout: 45_000 });
  await expect(main(page).getByRole("button", { name: "Message Ann's helper" })).toBeVisible();
  await expect(editButton(page)).toHaveCount(0);
  await expect(door(page)).toHaveCount(0);
  await expect(ok(page, "PATCH", `/api/agents/${annSmarty.id}`, { title: "Not Cid's to give" })).rejects.toThrow("answered 403");

  // Their own: the switch for the SMARTIES list is in "Edit", and not on "Identity" a second time.
  await page.goto(`/${company.issuePrefix}/agents/${cidSmarty.id}`);
  await editButton(page).click();
  const listed = page.getByRole("switch", { name: /in SMARTIES$/ });
  await expect(listed).toHaveCount(1);
  await expect(editSheet(page).getByRole("switch", { name: /in SMARTIES$/ })).toBeVisible();
  await page.keyboard.press("Escape");
  await door(page).click();
  await pagesList(page).getByRole("link", { name: "Identity", exact: true }).click();
  await expect(main(page).getByText("Instructions bundles are only available for local adapters.")).toBeVisible();
  await expect(listed).toHaveCount(0);
});

test("a name the server refuses stays in Edit with the reason, and is gone after closing", async ({ team }) => {
  const { b: { page }, company, agent, annSmarty } = team;
  await agent("Bookkeeper", { reportsTo: annSmarty.id });
  const second = await agent("Cashier", { reportsTo: annSmarty.id });
  await page.goto(`/${company.issuePrefix}/agents/${second.id}`);
  await editButton(page).click();
  const refused = page.waitForResponse(response => response.request().method() === "PATCH" && response.url().includes(`/api/agents/${second.id}`));
  const saves = trackRenames(page, second.id);
  await nameField(page).fill("Bookkeeper");
  await nameField(page).press("Enter");
  expect((await refused).status()).toBe(409);
  await expect(editSheet(page).getByRole("alert")).toContainText("already in use");
  await expect(nameField(page)).toHaveValue("Bookkeeper");
  await expect(nameField(page)).toBeEditable();

  await page.keyboard.press("Escape");
  await expect(editSheet(page)).toBeHidden();
  await expect(heading(page, "Cashier")).toBeVisible();
  const reason = page.getByText("already in use");
  await expect(reason).toHaveCount(0);
  await editButton(page).click();
  await expect(nameField(page)).toHaveValue("Cashier");
  await expect(reason).toHaveCount(0);

  // The X doesn't send a name again that was just refused.
  await nameField(page).fill("Bookkeeper");
  await nameField(page).press("Enter");
  await expect(editSheet(page).getByRole("alert")).toContainText("already in use");
  await editSheet(page).getByRole("button", { name: "Close", exact: true }).click();
  await expect(editSheet(page)).toBeHidden();
  await expect(editButton(page)).toBeFocused();
  await expect(reason).toHaveCount(0);
  expect(saves).toEqual(["Bookkeeper", "Bookkeeper"]);

  // A name saved by closing and refused only then: the page says so, because the sheet can't any more.
  await editButton(page).click();
  await nameField(page).fill("Bookkeeper");
  await editSheet(page).getByRole("button", { name: "Close", exact: true }).click();
  await expect(editSheet(page)).toBeHidden();
  await expect(main(page).getByText("already in use")).toBeVisible();
  await expect(heading(page, "Cashier")).toBeVisible();
  expect(saves).toHaveLength(3);
  expect((await ok<{ name: string }>(page, "GET", `/api/agents/${second.id}`)).name).toBe("Cashier");
});

test("closing Edit puts the keyboard back on its button", async ({ team }) => {
  const { b: { page }, company, agent, annSmarty } = team;
  const typist = await agent("Typist", { reportsTo: annSmarty.id });
  await page.goto(`/${company.issuePrefix}/agents/${typist.id}`);
  await expect(editButton(page)).toBeVisible({ timeout: 45_000 });
  const saves = trackRenames(page, typist.id);
  const ways: [string, () => Promise<unknown>][] = [
    ["Escape", () => page.keyboard.press("Escape")],
    ["the X", () => editSheet(page).getByRole("button", { name: "Close", exact: true }).press("Enter")],
    ["a click beside the sheet", () => page.mouse.click(300, 600)],
  ];
  for (const [way, close] of ways) {
    await editButton(page).press("Enter");
    await expect(nameField(page)).toBeFocused();
    await close();
    await expect(editSheet(page)).toBeHidden();
    await expect(editButton(page), `after ${way}`).toBeFocused();
  }
  // A name given up with Escape stays given up, even with the next key pressed while the sheet is on its way out.
  await editButton(page).press("Enter");
  await nameField(page).fill("Half a na");
  await page.keyboard.press("Escape");
  await page.keyboard.press("Tab");
  await expect(editSheet(page)).toBeHidden();
  await expect(heading(page, "Typist")).toBeVisible();
  expect(saves).toEqual([]);

  // A click beside the sheet saves the name.
  await editButton(page).click();
  await nameField(page).fill("Stenographer");
  await page.mouse.click(300, 600);
  await expect(heading(page, "Stenographer")).toBeVisible();
  await expect(editButton(page)).toBeFocused();
  expect(saves).toEqual(["Stenographer"]);
});

test("Edit stays open and still while a name or a picture is saved", async ({ team }) => {
  const { a, b: { page }, company, agent, annSmarty } = team;
  const painter = await agent("Painter", { reportsTo: annSmarty.id });
  await page.goto(`/${company.issuePrefix}/agents/${painter.id}`);
  await editButton(page).click();
  await expect(nameField(page)).toBeFocused();
  // The very elements on the screen now: a sheet or a page that is drawn anew is another one.
  const drawn = [await editSheet(page).elementHandle(), await nameField(page).elementHandle(), await nameBehindSheet(page).elementHandle()];
  const still = () => Promise.all(drawn.map(element => element!.evaluate(node => node.isConnected)));

  await nameField(page).fill("Sculptor");
  await nameField(page).press("Enter");
  await expect(page).toHaveURL(/\/agents\/sculptor\/overview$/);
  await expect(nameBehindSheet(page)).toHaveText("Sculptor");
  await expect(nameField(page)).toBeFocused();
  expect(await still()).toEqual([true, true, true]);

  await nameField(page).fill("Engraver");
  await nameField(page).press("Tab");
  await expect(page).toHaveURL(/\/agents\/engraver\/overview$/);
  await expect(nameBehindSheet(page)).toHaveText("Engraver");
  expect(await still()).toEqual([true, true, true]);
  await expect(nameField(page)).not.toBeFocused();
  expect(await editSheet(page).evaluate(sheet => sheet.contains(document.activeElement))).toBe(true);

  // Ann saves another picture for it meanwhile: the new one is there, and a half-typed name, too.
  const picture = editSheet(page).locator("img").first();
  const before = await picture.getAttribute("src");
  await nameField(page).fill("Half a na");
  const paletteId = before!.includes("cherry-pop") ? "deep-tide" : "cherry-pop";
  await ok(a.page, "PATCH", `/api/agents/${painter.id}`, { appearance: { schemaVersion: 1, characterVersion: "cap-v1", paletteId } });
  await expect(picture).not.toHaveAttribute("src", before!, { timeout: 30_000 });
  await expect(nameField(page)).toHaveValue("Half a na");
  expect(await still()).toEqual([true, true, true]);
  await page.keyboard.press("Escape");
  await expect(heading(page, "Engraver")).toBeVisible();
});

/** The browser's Back where the page is to stay: no new page comes, so there is nothing to wait for. */
const backStays = (page: Page) => page.goBack({ timeout: 2_000 }).catch(() => null);

test("the browser's Back closes Edit first and gives a half-typed name up", async ({ team }) => {
  const { b: { page }, company, agent, annSmarty } = team;
  const courier = await agent("Courier", { reportsTo: annSmarty.id });
  await page.goto(`/${company.issuePrefix}/agents/all`);
  await rosterOf(page).getByRole("link", { name: /Courier/ }).click();
  const saves = trackRenames(page, courier.id);

  await editButton(page).click();
  await nameField(page).fill("Half a na");
  await backStays(page);
  await expect(editSheet(page)).toBeHidden();
  await expect(page).toHaveURL(/\/agents\/courier\/overview$/);
  await expect(heading(page, "Courier")).toBeVisible();
  await expect(editButton(page)).toBeFocused();
  await editButton(page).click();
  await expect(nameField(page)).toHaveValue("Courier");
  expect(saves).toEqual([]);

  // Also after a rename, which changes the address below the open sheet.
  await nameField(page).fill("Messenger");
  await nameField(page).press("Enter");
  await expect(page).toHaveURL(/\/agents\/messenger\/overview$/);
  await backStays(page);
  await expect(editSheet(page)).toBeHidden();
  await expect(page).toHaveURL(/\/agents\/messenger\/overview$/);
  await expect(heading(page, "Messenger")).toBeVisible();
  await page.goBack();
  await expect(page).toHaveURL(/\/agents\/all$/);
  await expect(rosterOf(page)).toContainText("Messenger");
  expect(saves).toEqual(["Messenger"]);
});

test("an organization without any agent offers New Agent, until there is one", async ({ team, browser }) => {
  const { a } = team;
  const empty = await ok<{ id: string; issuePrefix: string }>(a.page, "POST", "/api/companies", { name: `EMPTY one page ${runId}` });
  const invitation = (page: Page) => main(page).getByText("Create your first agent to get started.");
  const newAgent = (page: Page) => main(page).getByRole("button", { name: "New Agent" });
  const check = async (page: Page) => {
    await page.goto(`/${empty.issuePrefix}/agents/all`);
    await expect(invitation(page)).toBeVisible({ timeout: 45_000 });
    await expect(main(page).getByText("Ask your main agent")).toHaveCount(0);
    expect(await sideways(page)).toBeLessThanOrEqual(0);
    await newAgent(page).click();
    await expect(page.getByRole("dialog")).toBeVisible();
    await page.keyboard.press("Escape");
    await expect(page.getByRole("dialog")).toBeHidden();
  };
  await check(a.page);
  await onPhone(browser, a, "4-ann-phone", check);

  await ok(a.page, "POST", `/api/companies/${empty.id}/agents`, {
    name: "First one", adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", "process.exit(0)"] },
  });
  await a.page.goto(`/${empty.issuePrefix}/agents/all`);
  await expect(rosterOf(a.page)).toContainText("First one", { timeout: 45_000 });
  await expect(invitation(a.page)).toHaveCount(0);
  await expect(newAgent(a.page)).toHaveCount(0);
});

/** What a person can read of each name in the list: all of it, its start, or too little. A name is cut by its own box,
 * by the edge of the screen, and by the pin and the chat button that stand over the row. The start is enough if it is
 * as long as the full list shows a very long name without pushing it sideways: 128 px less than the screen. */
const readNames = (page: Page) => rosterOf(page).locator("tbody tr").evaluateAll(rows => Object.fromEntries(rows.map((row) => {
  const name = row.querySelector<HTMLElement>(".agent-pin-text span[title]")!;
  const text = document.createRange();
  text.selectNodeContents(name);
  const box = name.getBoundingClientRect();
  const lines = [...text.getClientRects()].filter(line => line.top < box.bottom - 1);
  const end = Math.min(window.innerWidth, box.right,
    ...[...row.querySelectorAll("button")].map(button => button.getBoundingClientRect()).filter(cover => cover.width > 0).map(cover => cover.left));
  const whole = name.scrollHeight <= name.clientHeight && lines.every(line => line.left >= 0 && line.right <= end + 0.5);
  const seen = lines.reduce((sum, line) => sum + Math.max(0, Math.min(line.right, end) - line.left), 0);
  return [name.title, whole ? "whole" : seen >= window.innerWidth - 128 ? "start" : "too little"];
})));

test("on a phone and an upright tablet the list keeps the agents' names, also while one is at work", async ({ team, browser }) => {
  const { a, b, company, agent, putToWork, annSmarty } = team;
  const names = ["Restyle writer 1", "Restyle writer 2", "Shipping Code Opus reader 5", "Shipping Code Sonnet reader 9"];
  for (const name of names) await agent(name, { reportsTo: annSmarty.id });
  const long = "Quarterly-Reconciliation-and-Reporting-Coordinator for Northern Europe, the Baltics and the Nordic Countries";
  await agent(long, { reportsTo: annSmarty.id });
  const lead = await agent("Release lead", { reportsTo: annSmarty.id }, "setTimeout(() => {}, 600_000)");

  await onPhone(browser, b, "5-bea-phone-list", async (page) => {
    const everyWidth = expect.configure({ soft: true, timeout: 5_000 });
    const row = (name: string) => rosterOf(page).getByRole("row").filter({ hasText: name });
    const checkWidths = async (leadStatus: string) => {
      for (const width of [834, 768, 430, 390, 360, 320]) {
        await page.setViewportSize({ width, height: 844 });
        await page.goto(`/${company.issuePrefix}/agents/all`);
        await expect(row("Release lead").getByText(leadStatus, { exact: true }).filter({ visible: true })).toHaveCount(1, { timeout: 45_000 });
        await expect(row("Restyle writer 1").getByText("idle", { exact: true }).filter({ visible: true })).toHaveCount(1);
        const wanted = { ...Object.fromEntries([...names, "Release lead"].map(name => [name, "whole"])), [long]: expect.stringMatching(/^(whole|start)$/) };
        // Soft: a red run then tells about every width.
        await everyWidth.poll(() => readNames(page), `names at ${width}, the lead is ${leadStatus}`).toEqual(expect.objectContaining(wanted));
        everyWidth(await sideways(page), `sideways at ${width}, the lead is ${leadStatus}`).toBeLessThanOrEqual(0);
        await page.screenshot({ path: path.join(PICTURE_DIR, `list-${width}-${leadStatus}.png`) });
      }
    };
    await checkWidths("idle");
    const run = await putToWork(lead, "Prepare the release", row => row.status === "running");
    try {
      // The agent's own status follows its run's by a moment, and a list opened in between keeps the old one for a while.
      await expect.poll(async () => (await ok<{ status: string }>(a.page, "GET", `/api/agents/${lead.id}`)).status).toBe("running");
      await checkWidths("running");
      // The way to what it's doing stays, too.
      await row("Release lead").getByRole("link", { name: "Live" }).tap();
      await expect(page).toHaveURL(new RegExp(`/runs/${run.id}$`));
    } finally {
      await ok(a.page, "POST", `/api/heartbeat-runs/${run.id}/cancel`, {});
    }
  });
});

test("on a phone: the page, Edit, one run and what is behind Advanced", async ({ team, browser }) => {
  const { b, c, company, agent, putToWork, annSmarty } = team;
  const surveyor = await agent("Surveyor", { title: "Research", reportsTo: annSmarty.id });
  const run = await putToWork(surveyor, "Measure the north field", row => Boolean(row.finishedAt));

  await onPhone(browser, b, "6-bea-phone", async (page) => {
    await page.goto(`/${company.issuePrefix}/agents/all`);
    await rosterOf(page).getByRole("link", { name: /Surveyor/ }).tap();
    await expect(heading(page, "Surveyor")).toBeVisible({ timeout: 45_000 });
    await expect(main(page).getByText("Research", { exact: true })).toBeVisible();
    await expect(main(page).getByRole("button", { name: "Message Surveyor" })).toBeVisible();
    await expect(main(page).getByRole("button", { name: "New task" })).toBeVisible();
    await expect(main(page).getByRole("region", { name: "Reports to" })).toContainText("Ann's helper");
    await expect(main(page).getByRole("region", { name: "Recent tasks" })).toContainText("Measure the north field");
    await expect(page.getByRole("navigation", { name: /agent/i }).getByRole("link", { name: "Budgets" })).toHaveCount(0);
    await expect(door(page)).toHaveCount(0);
    expect(await sideways(page)).toBeLessThanOrEqual(0);

    await editButton(page).tap();
    await nameField(page).fill("Land surveyor");
    await nameField(page).press("Enter");
    await expect(page).toHaveURL(/\/agents\/land-surveyor\/overview$/);
    await expect(nameField(page)).toHaveValue("Land surveyor");
    await nameField(page).fill("Sea surveyor");
    await editSheet(page).getByRole("button", { name: "Close", exact: true }).tap();
    await expect(editSheet(page)).toBeHidden();
    await expect(heading(page, "Sea surveyor")).toBeVisible();
    await expect(editButton(page)).toBeFocused();
    await editButton(page).tap();
    await nameField(page).fill("Half a na");
    await backStays(page);
    await expect(editSheet(page)).toBeHidden();
    await expect(heading(page, "Sea surveyor")).toBeVisible();

    await page.goto(`/agents/${surveyor.id}/runs/${run.id}`);
    await expect(main(page).getByRole("button", { name: /Inspect run/ })).toBeVisible({ timeout: 45_000 });
    expect(await sideways(page)).toBeLessThanOrEqual(0);
  });

  await onPhone(browser, c, "7-cid-phone", async (page) => {
    await page.goto(`/${company.issuePrefix}/agents/${surveyor.id}`);
    await door(page).tap();
    await expect(page).toHaveURL(/\/agents\/sea-surveyor\/runtime$/);
    const pages = page.locator('[data-mobile-contextual-nav="agent"]');
    for (const name of ADVANCED_PAGES.filter(name => name !== "Overview")) {
      const link = pages.getByRole("link", { name, exact: true });
      await link.tap();
      await expect(link).toHaveAttribute("aria-current", "page");
      await expect(heading(page, "Sea surveyor").or(heading(page, name)).first()).toBeVisible({ timeout: 20_000 });
    }
    await pages.getByRole("link", { name: "Overview", exact: true }).tap();
    await expect(door(page)).toBeVisible();
    await expect(pages).toHaveCount(0);
  });
});
