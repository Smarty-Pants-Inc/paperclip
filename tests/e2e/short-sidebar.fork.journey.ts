import { randomUUID } from "node:crypto";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test, type Browser, type BrowserContextOptions, type Frame, type Locator, type Page } from "@playwright/test";

// Only throwaway people and their own data. The test instance keeps both
// organizations throughout, including when the operator restores the full UI.
// Each case goes on where the one before it left these people.
test.describe.configure({ mode: "serial" });
const pages = ["Inbox", "Projects", "Tasks", "Agents", "Routines", "Dashboard"];
const paths = ["/decisions", "/projects", "/issues", "/agents/all", "/routines", "/dashboard"];
const person = (name: string) => ({ name, email: `${randomUUID()}@example.test`, password: randomUUID() });
const owner = person("Ava Lake");
const colleague = person("Sam Brook");
type Company = { id: string; issuePrefix: string };
const root = (company: Company) => `/api/companies/${company.id}`;
const prefs = (company: Company) => `${root(company)}/sidebar-preferences/me`;
const nav = (page: Page) => page.getByRole("navigation", { name: "Workspace navigation" });
const button = (scope: Page | Locator, name: string) => scope.getByRole("button", { name, exact: true });
const more = (page: Page) => button(nav(page), "More workspace pages");
const flyout = (page: Page) => page.getByRole("dialog", { name: "More workspace pages" });
const account = (page: Page) => page.getByRole("dialog", { name: "Account" });
const phoneSize = { isMobile: true, hasTouch: true, viewport: { width: 375, height: 812 } };
type SavedBrowser = Exclude<BrowserContextOptions["storageState"], string | undefined>;

async function api<T = unknown>(page: Page, method: string, url: string, data?: unknown): Promise<T> {
  const response = await page.request.fetch(url, { method, data, headers: { Origin: new URL(page.url()).origin } });
  if (!response.ok()) throw new Error(`${method} ${url.split("/")[2]}: ${response.status()}`);
  return response.json();
}

async function signIn(page: Page, who: typeof owner, create = false) {
  if (create) {
    await page.goto("/auth");
    await button(page, "Create one").click();
    await page.getByLabel("Name", { exact: true }).fill(who.name);
  }
  await page.getByLabel("Email", { exact: true }).fill(who.email);
  await page.getByLabel("Password", { exact: true }).fill(who.password);
  await button(page, create ? "Create Account" : "Sign In").click();
  await expect(page).not.toHaveURL(/\/auth\b/, { timeout: 30_000 });
}

// A browser that signed in once, before the server had any organization, and still has that empty list.
async function browserWithoutOrganization(browser: Browser): Promise<SavedBrowser> {
  const context = await browser.newContext();
  try {
    const page = await context.newPage();
    await page.goto("/auth");
    await signIn(page, owner);
    await expect(page).toHaveURL("/onboarding");
    // Nobody waits forever: with no organization at all, any address still ends where it does without the setting.
    await page.goto("/NONE");
    await expect(page).toHaveURL("/NONE/dashboard");
    await page.goto("about:blank"); // Leaving the app saves what it has read.
    const saved = await context.storageState();
    const lists = saved.origins.flatMap(origin => origin.localStorage).filter(item => item.name.startsWith("paperclip:query-cache:") && item.name.endsWith(":root"));
    expect(lists.map(item => item.value), "The browser saved its empty list").toEqual([expect.stringContaining('"companies":[]')]);
    return saved;
  } finally {
    await context.close();
  }
}

async function join(newcomer: Page, admin: Page, company: Company) {
  const invite = await api<{ token: string }>(admin, "POST", `${root(company)}/invites`, {
    allowedJoinTypes: "human", humanRole: "operator",
  });
  await api(newcomer, "POST", `/api/invites/${invite.token}/accept`, { requestType: "human" });
}

async function setup(page: Page, browser: Browser) {
  await signIn(page, owner, true);
  await api(page, "POST", "/api/bootstrap/claim", {});
  await api(page, "PATCH", "/api/instance/settings/experimental", {
    enableAgentChat: true, enableClassicTaskInterface: false, enableRecords: true,
    enableIsolatedWorkspaces: true, enableCombinedInboxTasks: true,
  });
  const withoutOrganization = await browserWithoutOrganization(browser);
  const garden = await api<Company>(page, "POST", "/api/companies", { name: "Garden Studio" });
  const createAgent = (company: Company, name: string) => api<{ id: string }>(page, "POST", `${root(company)}/agents`, {
    name, adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", "process.exit(0)"] },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
  });
  const juniper = await createAgent(garden, "Juniper");
  const river = await api<Company>(page, "POST", "/api/companies", { name: "River Workshop" });
  await createAgent(river, "Willow");
  const task = await api<{ id: string; identifier: string }>(page, "POST", `${root(river)}/issues`, {
    title: "Plan the spring exhibition", status: "backlog",
  });
  const project = await api<{ id: string }>(page, "POST", `${root(river)}/projects`, { name: "Spring launch" });
  const helper = await createAgent(river, "Maple");
  const original = [
    "new-task", "/issues", `task:${river.id}:${task.id}`, "/decisions", "/apps", "/activity",
    "/skills", "/artifacts", "/records", "/search", "/settings", `project:${river.id}:${project.id}`,
    `agent-chat:${river.id}:${helper.id}`,
  ];
  const { userId } = await api<{ userId: string }>(page, "GET", prefs(river));
  await api(page, "PUT", prefs(river), {
    expectedUserId: userId, expectedPinnedNavigation: null, pinnedNavigation: original,
  });
  // Confirm the setup created a main agent before exercising the first redirect.
  expect(await api(page, "GET", `${root(garden)}/primary-agent/me`)).toMatchObject({ primaryAgentId: juniper.id });
  return {
    garden, river, original, withoutOrganization, taskPath: `/${river.issuePrefix}/issues/${task.identifier}`,
    home: `/${garden.issuePrefix}/chats/juniper`, otherHome: `/${river.issuePrefix}/chats/willow`,
  };
}

async function picture(page: Page, name: string) {
  await page.screenshot({ path: test.info().outputPath(`${name}.png`), animations: "disabled" });
}

// Workers inherit the main process's instance path, not its temporary home.
function serverHome() {
  return path.resolve(path.dirname(process.env.PAPERCLIP_E2E_SERVER_CONFIG!), "../..");
}

async function setMode(page: Page, mode: "regular" | "short") {
  writeFileSync(path.join(serverHome(), "sidebar-mode"), mode);
  // Ask for the page itself: that is where the next load finds the setting.
  await expect.poll(async () => (await (await page.request.get("/")).text())
    .includes('name="paperclip-hidden-menus" content="navigation.advanced ')).toBe(mode === "short");
}

async function pins(page: Page, company: Company) {
  return (await api<{ pinnedNavigation: string[] | null }>(page, "GET", prefs(company))).pinnedNavigation ?? [];
}

async function savePin(page: Page, action: Locator, touch = false) {
  const [saved] = await Promise.all([
    page.waitForResponse(r => r.request().method() === "PUT" && r.url().endsWith("/sidebar-preferences/me")),
    touch ? action.tap() : action.click(),
  ]);
  expect(saved.ok()).toBe(true);
}

async function menus(page: Page, who: typeof owner, device: string) {
  await expect(button(nav(page), "New task").first()).toBeVisible();
  await expect(button(page, "Global search")).toBeVisible();
  await page.getByRole("button", { name: /organization switcher$/ }).click();
  const list = page.getByRole("menu");
  await expect(list.getByRole("menuitem").filter({ hasText: "Garden Studio" })).toBeVisible();
  await expect(list.getByText(/^(Edit|Sign out)$/)).toHaveCount(0);
  await picture(page, `${device}-organizations`);
  await page.keyboard.press("Escape");
  await button(page, "Open account menu").click();
  const panel = account(page);
  await expect(panel.getByText(who.name, { exact: true })).toBeVisible();
  await expect(panel.getByRole("link", { name: "Settings" })).toBeVisible();
  await expect(panel.getByRole("button")).toHaveText(["Appearance", "Sign out"]);
  await picture(page, `${device}-account`);
  await expect(panel.getByRole("link")).toHaveCount(1);
  await expect(panel.getByText(who.email)).toHaveCount(0);
  await expect(panel.getByText(/Invite|Documentation|Server info/)).toHaveCount(0);
  await page.keyboard.press("Escape");
}

async function openDrawer(page: Page) {
  await button(page, "Open sidebar").tap();
  await expect(nav(page)).toBeInViewport();
}

async function destination(page: Page, target: string, action: () => Promise<unknown>) {
  // Observe actual browser history, including intermediate client-side redirects.
  const visited: string[] = [];
  const from = new URL(page.url()).pathname;
  const track = (frame: Frame) => {
    if (frame === page.mainFrame()) visited.push(new URL(frame.url()).pathname);
  };
  page.on("framenavigated", track);
  try {
    await action();
    await expect(page).toHaveURL(target, { timeout: 30_000 });
    await expect(page.getByRole("main")).toBeVisible();
    const path = new URL(page.url()).pathname;
    const company = "/" + path.split("/")[1];
    const allowed = new Set([from, "/auth", "/", company, company + "/", path]);
    const wrong = visited.filter(p => !allowed.has(p));
    expect(wrong, "no intermediate page before the destination").toEqual([]);
  } finally {
    page.off("framenavigated", track);
  }
}

// Open the first organization's address in the browser that remembers none. `listLast` is a slow network: the
// real answers with the list (the session brings it, too) wait until the settings have been read and drawn.
async function openFirstOrganization(browser: Browser, saved: SavedBrowser, address: string, home: string, { phone = false, listLast = false } = {}) {
  const context = await browser.newContext({ ...(phone ? phoneSize : {}), storageState: saved });
  let release = () => {};
  try {
    const page = await context.newPage();
    const lists = ["/api/auth/get-session", "/api/companies"];
    const waiting = new Set<string>();
    if (listLast) {
      const held = new Promise<void>(resolve => { release = resolve; });
      await page.route(url => lists.includes(url.pathname), async route => {
        waiting.add(new URL(route.request().url()).pathname);
        await held;
        await route.continue();
      });
    }
    await destination(page, home, async () => {
      const settings = page.waitForResponse(/\/api\/instance\/settings\/experimental$/);
      await page.goto(address);
      if (!listLast) return;
      await (await settings).finished();
      await expect.poll(() => [...waiting].sort(), "Both ways to the list are held").toEqual(lists);
      await expect(page.getByRole("main")).toBeVisible();
      await page.evaluate(() => new Promise<void>(done => requestAnimationFrame(() => requestAnimationFrame(() => done()))));
      expect(new URL(page.url()).pathname, "Nothing is decided before the list is there").toBe(address);
      await picture(page, `list-last-${phone ? "phone" : "desktop"}`);
      release();
    });
  } finally {
    release();
    await context.close();
  }
}

async function oldAddresses(page: Page, prefix: string) {
  const main = page.getByRole("main");
  const redirects: Record<string, string> = {
    settings: "company/settings", approvals: "approvals/pending", costs: "(activity/)?costs",
  };
  for (const [address, content] of [
    ["apps", /Plugins|Connect apps|Connectors|Most used/i],
    ["activity", /Audit|Activity/],
    ["skills", /skill/i],
    ["artifacts", /artifact/i],
    ["records", /Databases/i],
    ["search", /Search/],
    ["settings", /Appearance/], // The short Settings opens on You.
    ["goals", /No goals yet/],
    ["approvals", /No pending approvals/],
    ["companies", /River Workshop/],
    ["workspaces", /Workspace summary|No workspace activity/],
    ["dashboard/live", /Live agent runs/],
    ["costs", /Costs|Spend/],
    ["issues?view=mine", /Mine|My work|Plan the spring exhibition/],
  ] as const) {
    await test.step(`Direct link: ${address}`, async () => {
      await page.goto(`/${prefix}/${address}`);
      await expect(main).toContainText(content, { timeout: 10_000 });
      const expected = redirects[address] ?? address.split("?")[0];
      await expect(page).toHaveURL(new RegExp(`/${prefix}/${expected}(?:[?/#]|$)`));
    });
  }
}

async function shortPages(page: Page, labels: string[]) {
  await expect(nav(page)).toBeVisible();
  await expect(nav(page).locator(".design-sidebar-pinned-row a")).toHaveText(labels);
  await expect(nav(page).getByText("Smarts", { exact: true }), "no heading over the short list").toHaveCount(0);
  await expect(nav(page).getByRole("group", { name: "Pages", exact: true })).toBeVisible();
}

// A real local UI plug-in. The host supplies its props. No replacement for
// discovery, module loading or the built-in menus.
async function installPlugin(page: Page, name: string, capability: string, slots: { type: string; exportName: string }[], ui: string) {
  const folder = path.join(serverHome(), name);
  mkdirSync(path.join(folder, "dist/ui"), { recursive: true });
  const entrypoints = { worker: "./dist/worker.js", ui: "./dist/ui" };
  const manifest = {
    id: `example.${name}`, apiVersion: 1, version: "1.0.0", displayName: name,
    description: "Made for this journey", author: "Example", categories: ["ui"],
    capabilities: [capability], entrypoints,
    ui: { slots: slots.map(slot => ({ ...slot, id: slot.exportName.toLowerCase(), displayName: slot.exportName })) },
  };
  writeFileSync(path.join(folder, "package.json"), JSON.stringify({
    name, version: manifest.version, type: "module", private: true,
    paperclipPlugin: { manifest: "./dist/manifest.js", ...entrypoints },
  }));
  writeFileSync(path.join(folder, "dist/manifest.js"), `export default ${JSON.stringify(manifest)};`);
  const sdk = new URL("../../packages/plugins/sdk/dist/index.js", import.meta.url).href;
  writeFileSync(path.join(folder, entrypoints.worker), `
    import { definePlugin, runWorker } from ${JSON.stringify(sdk)};
    const plugin = definePlugin({ async setup() {}, async onHealth() { return { status: "ok" }; } });
    export default plugin;
    runWorker(plugin, import.meta.url);
  `);
  writeFileSync(path.join(folder, "dist/ui/index.js"), `import { createElement as h } from "react";\n${ui}`);
  const installed = await api<{ id: string }>(page, "POST", "/api/plugins/install", { packageName: folder, isLocalPath: true });
  await expect.poll(async () => {
    const entries = await api<{ pluginId: string }[]>(page, "GET", "/api/plugins/ui-contributions");
    return entries.some(entry => entry.pluginId === installed.id);
  }, { timeout: 30_000, message: `The server lists ${name}` }).toBe(true);
}

// Delay just the real settings read. Both layouts must keep their saved
// destination while it is outstanding, not just settle on it afterwards.
async function checkRestoredRows(page: Page, prefix: string) {
  const settings = /\/api\/instance\/settings\/experimental$/;
  let release!: () => void;
  const held = new Promise<void>(resolve => { release = resolve; });
  await page.route(settings, async route => {
    await held;
    await route.continue();
  });
  const viewport = page.viewportSize()!;
  const target = `/${prefix}/responsibilities`;
  try {
    await Promise.all([page.waitForRequest(settings), page.reload({ waitUntil: "domcontentloaded" })]);
    const group = nav(page).getByRole("group", { name: "Pages", exact: true });
    await expect(button(group, "Unpin Tasks")).toBeVisible();
    await picture(page, "waiting-sidebar");
    const dashboard = group.getByRole("link", { name: "Dashboard" });
    expect.soft(await dashboard.evaluateAll(rows => rows.map(row => row.getAttribute("href"))),
      "The restored sidebar keeps Responsibilities while checking").toEqual([target]);

    await page.setViewportSize({ width: 375, height: 812 });
    const bar = page.getByRole("navigation", { name: "Mobile navigation" });
    await expect(bar.getByRole("link", { name: "Tasks" })).toBeVisible();
    await picture(page, "waiting-phone");
    const home = bar.getByRole("link", { name: "Home" });
    expect.soft(await home.evaluateAll(rows => rows.map(row => row.getAttribute("href"))),
      "The restored phone keeps its Responsibilities link while checking").toEqual([target]);
  } finally {
    release();
    await page.unrouteAll({ behavior: "wait" });
    await page.setViewportSize(viewport);
  }
  await expect(nav(page).getByRole("link", { name: "Dashboard" })).toHaveAttribute("href", target);
}

async function checkPageOrder(page: Page) {
  const tasksFirst = ["/issues", "/decisions"];
  // The interleaved task case is exercised in River Workshop above. Cedar and
  // Pine have the old default pair of pages; the others arranged theirs.
  for (const [name, initial, expected] of [
    ["Cedar", ["/issues", "/decisions", "/apps", "task"], paths],
    ["Pine", ["/issues", "/decisions"], paths],
    ["Elm", ["/decisions", "/issues", "/apps"], ["/decisions", "/issues", "/projects", ...paths.slice(3)]],
    // All six are there already, in an order of their own: nothing may move.
    ["Birch", ["/dashboard", ...tasksFirst, "/projects", "/agents/all", "/routines"], ["/dashboard", ...tasksFirst, "/projects", "/agents/all", "/routines"]],
    // One more page before or behind the pair, and it's an order of their own, too.
    ["Rowan", ["/routines", ...tasksFirst], ["/routines", ...tasksFirst, "/projects", "/agents/all", "/dashboard"]],
    ["Aspen", [...tasksFirst, "/apps", "/dashboard"], [...tasksFirst, "/dashboard", "/projects", "/agents/all", "/routines"]],
  ] as const) {
    const company = await api<Company>(page, "POST", "/api/companies", { name });
    const { userId } = await api<{ userId: string }>(page, "GET", prefs(company));
    const hasTask = name === "Cedar";
    const task = hasTask ? await api<{ id: string; identifier: string }>(page, "POST", `${root(company)}/issues`, {
      title: "Find a venue", status: "backlog",
    }) : null;
    const taskKey = task && `task:${company.id}:${task.id}`;
    const original: string[] = ["new-task", ...initial.map(key => key === "task" ? taskKey! : key)];
    await api(page, "PUT", prefs(company), {
      expectedUserId: userId, expectedPinnedNavigation: null, pinnedNavigation: original,
    });
    await page.goto(`/${company.issuePrefix}/issues${task ? "/" + task.identifier : ""}`);
    const group = nav(page).getByRole("group", { name: "Pages", exact: true });
    await expect(button(group, "Unpin Dashboard")).toBeVisible();
    if (task) await expect(button(group, "Unpin Find a venue")).toBeVisible();
    await expect.poll(() => pins(page, company)).toEqual(expect.arrayContaining(paths));
    const saved = await pins(page, company);
    expect.soft(saved.filter(key => paths.includes(key)), `${name}: page order persisted on the server`).toEqual(expected);
    expect(saved.filter(key => !paths.includes(key) && original.includes(key))).toEqual(original.filter(key => !paths.includes(key)));
    const links = await group.getByRole("link").evaluateAll(rows => rows.map(row => row.getAttribute("href")));
    const expectedLinks = expected.map(address => `/${company.issuePrefix}${address}`);
    if (task) expectedLinks.push(`/${company.issuePrefix}/issues/${task.identifier}`);
    expect.soft(links, `${name}: the same order in the sidebar`).toEqual(expectedLinks);
  }
}

let world: Awaited<ReturnType<typeof setup>>;

test("Ava's first start, her pages, menus and home", async ({ page, browser }) => {
  world = await setup(page, browser);
  const { garden, river, original, withoutOrganization, taskPath, home, otherHome } = world;
  for (const phone of [false, true]) {
    await test.step(`First organization, its list comes last, ${phone ? "phone" : "computer"}: own chat, never the Dashboard`, () =>
      openFirstOrganization(browser, withoutOrganization, `/${garden.issuePrefix}`, home, { phone, listLast: true }));
  }
  await test.step("First organization, nothing held back: ten starts, by turns on the computer and the phone", async () => {
    for (let start = 0; start < 10; start++) {
      await openFirstOrganization(browser, withoutOrganization, `/${garden.issuePrefix}`, home, { phone: start % 2 === 1 });
    }
  });

  await test.step("New person: own chat and six pins without a heading", async () => {
    await destination(page, home, () => page.goto(`/${garden.issuePrefix}`));
    await shortPages(page, pages);
    await picture(page, "desktop-sidebar");
    await expect(more(page)).toHaveCount(0);
  });

  await test.step("Only the promised controls in the two menus and Search", async () => {
    await expect(nav(page).getByText("Smarties", { exact: true })).toBeVisible();
    await menus(page, owner, "desktop");
    await button(page, "Global search").click();
    const search = page.locator('[data-slot="command-list"]');
    await expect(search.getByText("Inbox", { exact: true })).toBeVisible();
    await expect(search.getByText(/^(Goals|Costs|My work|Approvals|Organizations|Workspaces)$/)).toHaveCount(0);
    await page.keyboard.press("Escape");
  });

  await test.step("Drag, save, unpin, reload, then restore the last missing page", async () => {
    await expect.poll(() => pins(page, garden)).toEqual(expect.arrayContaining(paths));
    const handle = button(nav(page), "Reorder pinned Projects");
    await handle.focus();
    await handle.press("Space");
    await expect(handle).toHaveAttribute("aria-pressed", "true");
    await handle.press("ArrowUp");
    const inbox = button(nav(page), "Reorder pinned Inbox");
    await expect.poll(async () => (await handle.boundingBox())!.y < (await inbox.boundingBox())!.y).toBe(true);
    await handle.press("Space");
    const reordered = ["Projects", "Inbox", ...pages.slice(2)];
    await shortPages(page, reordered);
    await expect.poll(async () => (await pins(page, garden)).filter(p => paths.includes(p))).toEqual(
      ["/projects", "/decisions", ...paths.slice(2)],
    );
    await nav(page).getByRole("link", { name: "Routines" }).hover();
    await savePin(page, button(nav(page), "Unpin Routines"));
    await page.reload();
    await shortPages(page, reordered.filter(label => label !== "Routines"));
    await more(page).click();
    await expect(flyout(page).getByRole("link")).toHaveText(["Routines"]);
    await flyout(page).getByRole("link").hover();
    await savePin(page, button(flyout(page), "Pin Routines"));
    await expect(more(page)).toHaveCount(0);
    await nav(page).getByRole("link", { name: "Routines" }).hover();
    await savePin(page, button(nav(page), "Unpin Routines"));
    await expect(more(page)).toBeVisible();
    await expect(more(page)).toHaveAttribute("aria-expanded", "false");
    await page.reload();
    await more(page).click();
    await flyout(page).getByRole("link").hover();
    await savePin(page, button(flyout(page), "Pin Routines"));
    await page.reload();
    await shortPages(page, [...reordered.filter(label => label !== "Routines"), "Routines"]);
  });

  await test.step("Bare address, switching and Back to app pick the right person's chat", async () => {
    await destination(page, home, () => page.goto("/"));
    await page.getByRole("button", { name: /organization switcher$/ }).click();
    await destination(page, otherHome, () => page.getByRole("menuitem").filter({ hasText: "River Workshop" }).click());
    await button(page, "Open account menu").click();
    await account(page).getByRole("link", { name: "Settings" }).click();
    await expect(page).toHaveURL(/\/company\/settings\/instance\/profile$/); // The short Settings opens on You.
    await destination(page, otherHome, () => page.getByRole("link", { name: "Back to app" }).click());
  });

  await test.step("An existing order, including a task between the two old pages, survives", async () => {
    await page.goto(taskPath);
    await expect(page.getByRole("main")).toContainText("Plan the spring exhibition");
    await expect.poll(() => pins(page, river)).toEqual(expect.arrayContaining([...original, ...paths]));
    const saved = await pins(page, river);
    expect(saved.filter(key => original.includes(key))).toEqual(original);
    await expect(nav(page).locator(".design-sidebar-pinned-row a")).toHaveText([
      "Tasks", /Plan the spring exhibition/, "Inbox", "Projects", "Agents", "Routines", "Dashboard", "Maple",
    ]);
    await expect(button(nav(page), "Unpin Spring launch")).toBeVisible();
    await expect(nav(page).getByText(/^(Search|Settings|Plugins|Audit|Skills|Artifacts|Databases)$/)).toHaveCount(0);
    await expect(more(page)).toHaveCount(0);
    const recent = await api<{ identifier: string }>(page, "POST", `${root(river)}/issues`, {
      title: "Check the opening hours", status: "backlog",
    });
    await page.goto(`/${river.issuePrefix}/issues/${recent.identifier}`);
    const recents = nav(page).getByRole("region", { name: "Recents" });
    await expect(recents.getByText("Check the opening hours", { exact: true })).toBeVisible();
    await expect(recents.getByText(/Plan the spring exhibition|Maple/)).toHaveCount(0);
    await picture(page, "desktop-recents");
  });
});

test("Signing out and in, old addresses, Sam's first visit and the operator's rollback", async ({ page, browser }) => {
  const { garden, river, taskPath, home } = world;
  await page.goto("/auth");
  await signIn(page, owner);

  await test.step("Sign out leaves the task behind; an expired session and a signed-out link keep it", async () => {
    await page.goto(taskPath);
    const task = page.getByRole("main").getByText("Plan the spring exhibition", { exact: true }).first();
    await expect(task).toBeVisible();
    await button(page, "Open account menu").click();
    await button(account(page), "Sign out").click();
    await expect(page).toHaveURL("/auth");
    // Sign out clears the remembered organization. Garden is first on a fresh sign-in.
    await destination(page, home, () => signIn(page, owner));

    const link = `${taskPath}?tab=activity#comment`;
    await page.goto(link);
    await expect(task).toBeVisible();
    await page.context().clearCookies();
    await page.reload();
    await expect(button(page, "Sign In")).toBeVisible();
    await destination(page, link, () => signIn(page, owner));
    await expect(task).toBeVisible();

    await button(page, "Open account menu").click();
    await button(account(page), "Sign out").click();
    await expect(page).toHaveURL("/auth");
    await page.goto(link);
    await expect(button(page, "Sign In")).toBeVisible();
    await destination(page, link, () => signIn(page, owner));
    await expect(task).toBeVisible();
  });

  await oldAddresses(page, river.issuePrefix);

  await test.step("Sam starts with no main agent and independent pins, even on a small phone", async () => {
    // Enrol through a separate browser: its pre-invite onboarding session
    // doesn't represent Sam signing in on a new phone after joining.
    const registration = await browser.newPage({ recordVideo: { dir: test.info().outputPath("registration") } });
    try {
      await signIn(registration, colleague, true);
      await join(registration, page, garden);
      expect(await api(registration, "GET", `${root(garden)}/primary-agent/me`)).toMatchObject({ primaryAgentId: null });
    } finally {
      await registration.close();
    }
    const phone = await browser.newContext({
      ...phoneSize,
      recordVideo: { dir: test.info().outputPath("phone"), size: { width: 375, height: 812 } },
    });
    try {
      const sam = await phone.newPage();
      await sam.goto("/auth");
      const dashboard = `/${garden.issuePrefix}/dashboard`;
      await destination(sam, dashboard, () => signIn(sam, colleague));
      await expect(sam.getByRole("main")).toContainText("Pending Approvals");
      await expect(sam.getByRole("main").locator('a[href$="/approvals"],a[href$="/dashboard/live"]')).toHaveCount(0);
      await expect(sam.getByRole("navigation", { name: "Mobile navigation" }).getByRole("link")).toHaveText(["Tasks", "Inbox"]);
      await openDrawer(sam);
      await shortPages(sam, pages);
      await picture(sam, "phone-sidebar");
      await menus(sam, colleague, "phone");
      await expect.poll(() => pins(sam, garden)).toEqual(expect.arrayContaining(paths));
      for (const name of pages) {
        await savePin(sam, button(nav(sam), `Unpin ${name}`), true);
      }
      for (const [width, height] of [[375, 812], [320, 568]] as const) {
        await sam.setViewportSize({ width, height });
        await sam.goto(`/${garden.issuePrefix}/issues`);
        await openDrawer(sam);
        await more(sam).tap();
        const box = flyout(sam);
        await expect(box.getByRole("link")).toHaveText(pages);
        await expect(box).toBeInViewport({ ratio: 1 });
        const bounds = (await box.boundingBox())!;
        expect(bounds.x).toBeGreaterThanOrEqual(0);
        expect(bounds.y).toBeGreaterThanOrEqual(0);
        expect(bounds.x + bounds.width).toBeLessThanOrEqual(width);
        expect(bounds.y + bounds.height).toBeLessThanOrEqual(height);
        const last = box.getByRole("link").last();
        await last.scrollIntoViewIfNeeded();
        await expect(last).toHaveAccessibleName("Dashboard");
        await expect(last).toBeInViewport({ ratio: 1 });
        await picture(sam, `more-${width}x${height}`);
        await last.tap();
        await expect(sam).toHaveURL(dashboard);
      }
      await expect.poll(async () => (await pins(sam, garden)).filter(key => paths.includes(key))).toEqual([]);
      await expect.poll(() => pins(page, garden)).toEqual(expect.arrayContaining(paths));
    } finally {
      await phone.close();
    }
  });

  await test.step("Responsibilities still comes first, with no duplicate Dashboard", async () => {
    const setResponsibilities = (value: boolean) =>
      api(page, "PATCH", "/api/instance/settings/experimental", { enableResponsibilities: value });
    await setResponsibilities(true);
    await destination(page, `/${garden.issuePrefix}/responsibilities`, () => page.goto(`/${garden.issuePrefix}`));
    const group = nav(page).getByRole("group", { name: "Pages", exact: true });
    await expect(group.getByRole("link").first()).toHaveAttribute("href", /\/responsibilities$/);
    await expect(group.getByRole("link", { name: "Dashboard" })).toHaveCount(1);
    await expect(more(page)).toHaveCount(0);
    await test.step("No jump while verifying the restored Responsibilities flag", async () => {
      await checkRestoredRows(page, garden.issuePrefix);
    });
    await setResponsibilities(false);
    await destination(page, home, () => page.goto(`/${garden.issuePrefix}`));
  });

  await test.step("Restore the old sidebar, fold it and shorten it again", async () => {
    const saved = await pins(page, river);
    await setMode(page, "regular");
    await destination(page, `/${river.issuePrefix}/dashboard`, () => page.goto(`/${river.issuePrefix}`));
    for (const label of ["Plugins", "Audit", "Skills", "Artifacts", "Databases", "Search", "Settings"]) {
      await expect(button(nav(page), `Unpin ${label}`)).toBeVisible();
    }
    // Every page is pinned here, so nothing is left for "More".
    await expect(more(page)).toHaveCount(0);
    await expect(nav(page).getByText("Smarts", { exact: true })).toBeVisible();
    expect(await pins(page, river)).toEqual(saved);
    await picture(page, "desktop-restored");
    await page.getByRole("button", { name: /organization switcher$/ }).click();
    await expect(button(page.getByRole("menu"), "Edit")).toBeVisible();
    await expect(page.getByRole("menuitem", { name: "Sign out" })).toBeVisible();
    await page.keyboard.press("Escape");
    await button(page, "Open account menu").click();
    await expect(account(page).getByRole("link", { name: "Documentation" })).toBeVisible();
    await page.keyboard.press("Escape");
    await button(nav(page), "Collapse Smarts").click();
    await expect(button(nav(page), "Expand Smarts")).toBeVisible();
    await expect(button(nav(page), "Unpin Tasks")).toBeHidden();
    await picture(page, "desktop-folded");
    await setMode(page, "short");
    await page.reload();
    const group = nav(page).getByRole("group", { name: "Pages", exact: true });
    await expect(button(group, "Unpin Tasks")).toBeVisible();
    await expect(button(group, "Unpin Plugins")).toHaveCount(0);
    await picture(page, "desktop-unfolded");
    await expect(nav(page).getByText("Smarts", { exact: true })).toHaveCount(0);
    expect(await pins(page, river)).toEqual(saved);
  });
});

// A server that really can't answer one question: for a while its own database lacks a column which that needs.
async function withoutColumn(table: string, column: string, work: (mend: () => Promise<void>) => Promise<void>) {
  const { database } = JSON.parse(readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  const sql = postgres(database.connectionString, { max: 1, onnotice() {} });
  let missing = false;
  const rename = async (from: string, to: string) => {
    await sql.unsafe(`alter table ${table} rename column ${from} to ${to}`);
    missing = !missing;
  };
  const mend = async () => { if (missing) await rename("away", column); };
  try {
    await rename(column, "away");
    await work(mend);
  } finally {
    await mend();
    await sql.end();
  }
}

test("What can't be read says so, and every other way in ends at the right home", async ({ page, browser }) => {
  await page.goto("/auth");
  await signIn(page, owner);
  const { garden, river, home, otherHome } = world;
  const main = page.getByRole("main");

  for (const phone of [false, true]) {
    await test.step(`A new browser, and the organizations can't be read, ${phone ? "phone" : "computer"}: a message and Retry`, async () => {
      const { cookies } = await page.context().storageState();
      const context = await browser.newContext({ ...(phone ? phoneSize : {}), storageState: { cookies, origins: [] } });
      try {
        const visitor = await context.newPage();
        let asked = 0;
        visitor.on("request", request => { if (new URL(request.url()).pathname === "/api/companies") asked++; });
        await withoutColumn("companies", "feedback_data_sharing_terms_version", async mend => {
          await visitor.goto(`/${garden.issuePrefix}`);
          const problem = visitor.getByRole("main").getByText(/Couldn[’']t load your organizations/);
          await expect(problem).toBeVisible({ timeout: 30_000 });
          if (phone) await openDrawer(visitor);
          await visitor.getByRole("button", { name: /organization switcher$/ }).click();
          const list = visitor.getByRole("menu");
          await expect(list.getByText("Couldn't load organizations", { exact: true })).toBeVisible();
          await expect(list.getByRole("menuitem", { name: "Try again" })).toBeVisible();
          await picture(visitor, `no-organizations-${phone ? "phone" : "desktop"}`);
          await visitor.keyboard.press("Escape");
          await expect(problem).toBeVisible();
          expect(asked, "The page doesn't ask over and over").toBeLessThan(10);
          await mend();
        });
        if (phone) await visitor.goto(`/${garden.issuePrefix}`);
        else await button(visitor, "Retry").click();
        await expect(visitor).toHaveURL(home, { timeout: 30_000 });
      } finally {
        await context.close();
      }
    });
  }

  await test.step("The main agent can't be read: neither an old “none” nor an old agent decides", async () => {
    const context = await browser.newContext();
    try {
      const sam = await context.newPage();
      await sam.goto("/auth");
      await destination(sam, `/${garden.issuePrefix}/dashboard`, () => signIn(sam, colleague));
      const { userId } = await api<{ userId: string }>(sam, "GET", prefs(garden));
      for (const name of ["Clover", "Fern"]) {
        await sam.goto("about:blank"); // Leaving the app saves what it has read.
        const agent = await api<{ id: string }>(page, "POST", `${root(garden)}/agents`, {
          name, adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", "process.exit(0)"] },
          runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
        });
        await api(page, "PUT", `${root(garden)}/primary-agents/${userId}`, { primaryAgentId: agent.id });
        await withoutColumn("user_company_preferences", "primary_agent_id", async () => {
          for (const address of [`/${garden.issuePrefix}`, "/"]) {
            await sam.goto(address);
            await expect(sam.getByText(/Couldn[’']t load your main agent/)).toBeVisible({ timeout: 30_000 });
            expect(new URL(sam.url()).pathname).toBe(address);
          }
          await picture(sam, `no-answer-${name.toLowerCase()}`);
        });
        await destination(sam, `/${garden.issuePrefix}/chats/${name.toLowerCase()}`, () => button(sam, "Retry").click());
      }

      const barn = await api<Company>(page, "POST", "/api/companies", { name: "Old Barn" });
      await join(sam, page, barn);
      await api(page, "POST", `${root(barn)}/archive`, {});
      await sam.goto(`/${barn.issuePrefix}/issues`);
      await expect(sam.getByText("Old Barn is archived", { exact: true })).toBeVisible();
      await expect(sam, "An archived organization's address leads to the chat, too").toHaveURL(`/${garden.issuePrefix}/chats/fern`, { timeout: 30_000 });
    } finally {
      await context.close();
    }
  });

  await test.step("Dashboard: approvals lead to the Inbox, and the runs that don't fit are only counted", async () => {
    const agents = await Promise.all([1, 2, 3, 4, 5, 6].map(number => api<{ id: string }>(page, "POST", `${root(garden)}/agents`, {
      name: `Runner ${number}`, adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "setTimeout(() => {}, 600_000)"], graceSec: 1 },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    })));
    const runs: { id: string }[] = [];
    try {
      for (const agent of agents) runs.push(await api(page, "POST", `/api/agents/${agent.id}/heartbeat/invoke`, {}));
      const working = async () => (await api<{ status: string }[]>(page, "GET", `${root(garden)}/live-runs`)).filter(run => run.status === "running").length;
      await expect.poll(working, { timeout: 60_000 }).toBe(6);
      const rest = main.getByText("2 more active/recent runs", { exact: true });
      await page.goto(`/${garden.issuePrefix}/dashboard`);
      await expect(rest).toBeVisible({ timeout: 30_000 });
      await expect(main.locator('a[href$="/dashboard/live"]')).toHaveCount(0);
      await picture(page, "desktop-runs");
      await main.getByRole("link", { name: /Pending Approvals/ }).click();
      await expect(page).toHaveURL(`/${garden.issuePrefix}/decisions`);
      await setMode(page, "regular");
      await page.goto(`/${garden.issuePrefix}/dashboard`);
      await expect(rest).toHaveAttribute("href", `/${garden.issuePrefix}/dashboard/live`);
      await expect(main.getByRole("link", { name: /Pending Approvals/ })).toHaveAttribute("href", `/${garden.issuePrefix}/approvals`);
    } finally {
      await setMode(page, "short");
      for (const run of runs) await api(page, "POST", `/api/heartbeat-runs/${run.id}/cancel`, {});
    }
  });

  await test.step("Search opens the sidebar's Inbox", async () => {
    await page.goto(`/${garden.issuePrefix}/issues`);
    await button(page, "Global search").click();
    await page.locator('[data-slot="command-list"]').getByText("Inbox", { exact: true }).click();
    await expect(page).toHaveURL(`/${garden.issuePrefix}/decisions`);
  });

  await test.step("Changing the organization in the list of them leads to the person's own chat there", async () => {
    await page.goto(`/${garden.issuePrefix}/companies`);
    await destination(page, otherHome, () => main.getByRole("button", { name: /River Workshop/ }).click());
  });

  await test.step("Two tabs: signed out in one, whoever signs in next in the other starts at home", async () => {
    const other = await page.context().newPage();
    await page.goto(`/${river.issuePrefix}/issues`);
    await other.goto(`/${river.issuePrefix}/projects`);
    await expect(nav(other)).toBeVisible();
    await button(page, "Open account menu").click();
    await button(account(page), "Sign out").click();
    await expect(page).toHaveURL("/auth");
    await expect(button(other, "Sign In")).toBeVisible({ timeout: 30_000 });
    await destination(other, home, () => signIn(other, owner));
    // The same browser goes to Sam. Nothing of Ava's decides where he lands.
    await button(other, "Open account menu").click();
    await button(account(other), "Sign out").click();
    await expect(other).toHaveURL("/auth");
    await destination(other, `/${garden.issuePrefix}/chats/fern`, () => signIn(other, colleague));
    await expect(button(other, "Open account menu")).toContainText("Sam Brook");
    await other.close();
  });
});

// The page's own live connection to the server. Only its opening can be held back; everything the server sends passes unchanged.
async function watchLive(page: Page, company: Company) {
  let mayOpen: Promise<void> = Promise.resolve();
  await page.routeWebSocket("**/api/companies/*/events/ws", async socket => {
    await mayOpen;
    socket.connectToServer();
  });
  await page.addInitScript(() => {
    const live = { sockets: [] as WebSocket[], heard: [] as { action: string; at: number }[] };
    const Socket = window.WebSocket;
    window.WebSocket = class extends Socket {
      constructor(url: string | URL, protocols?: string | string[]) {
        super(url, protocols);
        live.sockets.push(this);
        this.addEventListener("message", ({ data }) => {
          const action = /"action":"([^"]+)"/.exec(String(data))?.[1];
          if (action) live.heard.push({ action, at: performance.now() });
        });
      }
    };
    performance.setResourceTimingBufferSize(10_000);
    Object.assign(window, { live });
  });
  type Live = { live: { sockets: WebSocket[]; heard: { action: string; at: number }[] } };
  const heard = (action: string) => page.evaluate(action => (window as unknown as Live).live.heard.filter(event => event.action.startsWith(action)).length, action);
  return {
    hold: () => {
      let open = () => {};
      mayOpen = new Promise<void>(resolve => { open = resolve; });
      return open;
    },
    opened: () => expect.poll(() => page.evaluate(id => (window as unknown as Live).live.sockets
      .some(socket => socket.url.includes(id) && socket.readyState === WebSocket.OPEN), company.id), "The live connection is open").toBe(true),
    heard,
    // The event of the change number `count` is there, and the page has asked for the list that it renews. So it has taken the event in.
    taken: (action: string, count: number) => expect.poll(() => page.evaluate(({ action, count, list }) => {
      const event = (window as unknown as Live).live.heard.filter(event => event.action.startsWith(action))[count];
      return !!event && performance.getEntriesByType("resource").some(read => read.name.endsWith(list) && read.startTime >= event.at);
    }, { action, count, list: `${root(company)}/primary-agents` }), `The page has taken in the event ${action}`).toBe(true),
  };
}

test("Coming back opens the main agent of now, whatever changed elsewhere and however late the answers are", async ({ page }) => {
  await page.goto("/auth");
  const { garden, home, otherHome } = world;
  const live = await watchLive(page, garden);
  await signIn(page, owner);
  const main = page.getByRole("main");
  const enter = async (name: string, target: string, agent: string) => {
    await page.getByRole("button", { name: /organization switcher$/ }).click();
    await destination(page, target, () => page.getByRole("menuitem").filter({ hasText: name }).click());
    await expect(main.getByText(`Work with ${agent}`).first()).toBeVisible();
  };
  const leave = () => enter("River Workshop", otherHome, "Willow");
  const back = (agent: string) => enter("Garden Studio", `/${garden.issuePrefix}/chats/${agent.toLowerCase()}`, agent);
  const choose = (agentId: string) => api(page, "PUT", `${root(garden)}/primary-agent/me`, { primaryAgentId: agentId });
  const hire = async (name: string) => (await api<{ id: string }>(page, "POST", `${root(garden)}/agents`, {
    name, adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", "process.exit(0)"] },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
  })).id;
  const question = `**${root(garden)}/primary-agent/me`;
  const list = `**${root(garden)}/agents`;
  // Holds the server's own answers back as long as `old` says so, then delivers them. None is made up.
  // The route stays: taking it away while the page sends its next request can lose that request.
  const hold = async (url: string, old: (answer: any, count: number) => boolean) => {
    let deliver = () => {};
    const late = new Promise<void>(resolve => { deliver = resolve; });
    const held: Promise<unknown>[] = [];
    let delivered = false;
    await page.route(url, async route => {
      const response = await route.fetch();
      if (delivered || !old(await response.json(), held.length)) return route.fulfill({ response });
      const delivery = late.then(() => route.fulfill({ response }));
      held.push(delivery);
      await delivery;
    });
    return {
      held: () => held.length,
      deliver: async () => {
        delivered = true;
        deliver();
        await Promise.all(held);
      },
    };
  };
  const start = async () => {
    await page.getByRole("button", { name: /organization switcher$/ }).click();
    await page.getByRole("menuitem").filter({ hasText: "Garden Studio" }).click();
  };
  // Makes one change, once, while the page listens, and goes on when the page has taken it in.
  const elsewhere = async (action: string, change: () => Promise<unknown>) => {
    await live.opened();
    const count = await live.heard(action);
    await change();
    await live.taken(action, count);
  };
  // Nobody may land in the chat of the agent from before, and the sidebar may not go back to that agent.
  const opened = async (agent: string) => {
    await expect(page).toHaveURL(`/${garden.issuePrefix}/chats/${agent.toLowerCase()}`, { timeout: 30_000 });
    await expect(main.getByText(`Work with ${agent}`).first()).toBeVisible();
    await expect(nav(page).getByRole("link", { name: agent, exact: true })).toBeVisible();
  };
  const { primaryAgentId: juniper } = await api<{ primaryAgentId: string }>(page, "GET", `${root(garden)}/primary-agent/me`);
  let poppy = "";

  await test.step("Changed while the person was in another organization, to an agent this browser has never heard of", async () => {
    await page.goto(`/${garden.issuePrefix}`);
    await expect(page).toHaveURL(home, { timeout: 30_000 });
    await leave();
    poppy = await hire("Poppy");
    await choose(poppy);
    await back("Poppy");
    await leave();
    await choose(juniper);
    await back("Juniper");
  });

  await test.step("The answer of an earlier visit is still on its way", async () => {
    const answers = await hold(question, (answer, count) => answer.primaryAgentId === juniper && count === 0);
    await page.goto(`/${garden.issuePrefix}/issues`);
    await expect.poll(answers.held).toBe(1);
    await leave();
    await choose(poppy);
    await back("Poppy");
    await answers.deliver();
    await page.evaluate(() => new Promise<void>(done => requestAnimationFrame(() => requestAnimationFrame(() => done()))));
    await opened("Poppy");
  });

  await test.step("The list of agents is slow, and the main agent changes in the meantime", async () => {
    await leave();
    const answers = await hold(list, () => true);
    await start();
    await expect.poll(answers.held).toBeGreaterThan(0);
    await elsewhere("primary_agent.", () => choose(juniper));
    await expect(nav(page).getByRole("link", { name: "Juniper", exact: true })).toBeVisible();
    await expect(page).toHaveURL(`/${garden.issuePrefix}`);
    await answers.deliver();
    await opened("Juniper");
  });

  await test.step("The main agent changes while the answer about it is on its way", async () => {
    await leave();
    const answers = await hold(question, answer => answer.primaryAgentId === juniper);
    await start();
    await expect.poll(answers.held).toBeGreaterThan(0);
    await elsewhere("primary_agent.", () => choose(poppy));
    await answers.deliver();
    await opened("Poppy");
  });

  await test.step("It changes on the first visit, before the page's live connection is open", async () => {
    const open = live.hold();
    const answers = await hold(question, answer => answer.primaryAgentId === poppy);
    await page.goto(`/${garden.issuePrefix}`);
    await expect.poll(answers.held, "The sidebar and the way home have asked").toBe(2);
    await choose(juniper);
    open();
    await live.opened();
    await answers.deliver();
    await opened("Juniper");
  });

  let sorrel = "";
  await test.step("The list is slow, and an agent gets a new name before it becomes the main agent", async () => {
    sorrel = await hire("Fennel");
    await leave();
    const answers = await hold(list, (_, count) => count === 0);
    await start();
    await expect.poll(answers.held).toBe(1);
    await elsewhere("agent.updated", () => api(page, "PATCH", `/api/agents/${sorrel}`, { name: "Sorrel" }));
    await elsewhere("primary_agent.", () => choose(sorrel));
    await answers.deliver();
    await opened("Sorrel");
  });

  await test.step("It changes with every answer: the page opens none that it knows is old, and offers Retry in the end", async () => {
    await leave();
    let busy = true;
    let chosen = sorrel;
    let changes: Promise<unknown> = Promise.resolve(); // One after the other, also when two answers are on their way.
    await page.route(question, async route => {
      const response = await route.fetch();
      if (busy) {
        await (changes = changes.then(() => {
          chosen = chosen === sorrel ? poppy : sorrel;
          return elsewhere("primary_agent.", () => choose(chosen));
        }));
      }
      await route.fulfill({ response });
    });
    await start();
    await expect(main.getByText("Couldn't load your main agent")).toBeVisible({ timeout: 90_000 });
    await expect(page).toHaveURL(`/${garden.issuePrefix}`);
    await expect(button(page, "Retry")).toBeVisible();
    busy = false;
    await changes;
    // The event of the last change can make the page ask again by itself; otherwise Retry does.
    await expect(async () => {
      if (await button(page, "Retry").isVisible()) await button(page, "Retry").click({ timeout: 1_000 });
      await expect(page).toHaveURL(/\/chats\//, { timeout: 5_000 });
    }).toPass({ timeout: 30_000 });
    await opened(chosen === sorrel ? "Sorrel" : "Poppy");
  });

  await leave();
  await choose(juniper);
  await back("Juniper");
  await page.unrouteAll({ behavior: "ignoreErrors" });
});

test("Plug-ins: the organization switcher stays, entries of the account menu go with the short menus", async ({ page, browser }) => {
  await page.goto("/auth");
  await signIn(page, owner);
  const { garden } = world;
  await installPlugin(page, "test-switcher", "ui.sidebar.register", [{ type: "organizationSwitcher", exportName: "Organizations" }], `
    export function Organizations({ organizationSwitcher: menu }) {
      return h("div", null,
        h("button", { onClick: () => menu.onOpenChange(!menu.open) }, "All organizations"),
        menu.open && h("div", null, menu.currentCompany.name, " · Second server"));
    }
  `);
  await installPlugin(page, "test-entries", "ui.action.register", [
    { type: "sidebarAccountMenuAction", exportName: "Entry" },
    { type: "sidebarAccountMenuHeaderMeta", exportName: "Meta" },
    { type: "sidebarFooterAction", exportName: "Footer" },
  ], `
    export const Entry = () => h("button", null, "Order a badge");
    export const Meta = () => h("span", null, "Badge 12");
    export const Footer = () => h("button", null, "Badge desk");
  `);
  // Start with a fresh browser so it has no pre-install list of plug-ins.
  await setMode(page, "regular");
  const fresh = await browser.newPage({ recordVideo: { dir: test.info().outputPath("plug-ins") } });
  const entries = async (count: number) => {
    await expect(button(fresh, "Badge desk")).toHaveCount(count);
    await expect(fresh.getByRole("link", { name: "Share feedback" })).toHaveCount(count);
    await button(fresh, "Open account menu").click();
    await expect(account(fresh).getByRole("button", { name: "Sign out" })).toBeVisible();
    await expect(button(account(fresh), "Order a badge")).toHaveCount(count);
    await expect(account(fresh).getByText("Badge 12", { exact: true })).toHaveCount(count);
    await fresh.keyboard.press("Escape");
  };
  try {
    await fresh.goto("/auth");
    await signIn(fresh, owner);
    await fresh.goto(`/${garden.issuePrefix}/issues`);
    const trigger = button(fresh, "All organizations");
    const second = fresh.getByText("Garden Studio · Second server", { exact: true });
    await trigger.click();
    await expect(second).toBeVisible();
    await picture(fresh, "regular-plugin");
    await entries(1);
    await setMode(fresh, "short");
    await fresh.reload();
    await expect(nav(fresh).getByRole("group", { name: "Pages", exact: true })).toBeVisible();
    await expect(trigger, "The short sidebar must not replace the installed organization switcher").toBeVisible();
    await trigger.click();
    await expect(second).toBeVisible();
    await expect(fresh.getByRole("button", { name: /organization switcher$/ })).toHaveCount(0);
    await picture(fresh, "short-plugin");
    await entries(0);
  } finally {
    await setMode(page, "short");
    await fresh.close();
  }
});

// Last, because its organizations would join the choice of the first one above.
test("A first visit adds what's missing: the untouched default takes the new order, any other stays", async ({ page }) => {
  await page.goto("/auth");
  await signIn(page, owner);
  await checkPageOrder(page);
});
