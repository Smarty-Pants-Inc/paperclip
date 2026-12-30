import { randomUUID } from "node:crypto";
import { mkdirSync, writeFileSync } from "node:fs";
import path from "node:path";
import { expect, test, type Browser, type BrowserContextOptions, type Frame, type Locator, type Page } from "@playwright/test";

// Only throwaway people and their own data. The test instance keeps both
// organizations throughout, including when the operator restores the full UI.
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
  return { garden, river, original, withoutOrganization, taskPath: `/${river.issuePrefix}/issues/${task.identifier}` };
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
  await expect(panel.getByRole("button")).toHaveText([/Switch to (light|dark) mode/, "Sign out"]);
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
    const allowed = new Set(["/auth", "/", company, company + "/", path]);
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
    ["settings", /General/],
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

// A real local UI plug-in. The host supplies open/close and the selected
// company. No replacement for discovery, module loading or the built-in menu.
async function installSwitcher(page: Page) {
  const folder = path.join(serverHome(), "test-switcher");
  mkdirSync(path.join(folder, "dist/ui"), { recursive: true });
  const entrypoints = { worker: "./dist/worker.js", ui: "./dist/ui" };
  const manifest = {
    id: "example.test-switcher", apiVersion: 1, version: "1.0.0", displayName: "Test switcher",
    description: "Organization navigation", author: "Example", categories: ["ui"],
    capabilities: ["ui.sidebar.register"], entrypoints,
    ui: { slots: [{ type: "organizationSwitcher", id: "organizations", displayName: "Organizations", exportName: "Organizations" }] },
  };
  writeFileSync(path.join(folder, "package.json"), JSON.stringify({
    name: "test-switcher", version: manifest.version, type: "module", private: true,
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
  writeFileSync(path.join(folder, "dist/ui/index.js"), `
    import { createElement as h } from "react";
    export function Organizations({ organizationSwitcher: menu }) {
      return h("div", null,
        h("button", { onClick: () => menu.onOpenChange(!menu.open) }, "All organizations"),
        menu.open && h("div", null, menu.currentCompany.name, " · Second server"));
    }
  `);
  const installed = await api<{ id: string }>(page, "POST", "/api/plugins/install", { packageName: folder, isLocalPath: true });
  await expect.poll(async () => {
    const entries = await api<{ pluginId: string }[]>(page, "GET", "/api/plugins/ui-contributions");
    return entries.some(entry => entry.pluginId === installed.id);
  }, { timeout: 30_000, message: "The server lists the installed switcher" }).toBe(true);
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
  // The interleaved task case is exercised in River Workshop above. These
  // people have the old adjacent pair, or have explicitly reversed it.
  for (const [name, initial, expected] of [
    ["Cedar", ["/issues", "/decisions", "/apps", "task"], paths],
    ["Pine", ["/issues", "/decisions"], paths],
    ["Elm", ["/decisions", "/issues", "/apps"], ["/decisions", "/issues", "/projects", ...paths.slice(3)]],
  ] as const) {
    const company = await api<Company>(page, "POST", "/api/companies", { name });
    const { userId } = await api<{ userId: string }>(page, "GET", prefs(company));
    const hasTask = name === "Cedar";
    const task = hasTask ? await api<{ id: string; identifier: string }>(page, "POST", `${root(company)}/issues`, {
      title: "Find a venue", status: "backlog",
    }) : null;
    const taskKey = task && `task:${company.id}:${task.id}`;
    const original = ["new-task", ...initial.map(key => key === "task" ? taskKey! : key)];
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

test("Ava's pages, menus and home, Sam's first visit and the operator's rollback", async ({ page, browser }) => {
  const { garden, river, original, withoutOrganization, taskPath } = await setup(page, browser);
  const home = `/${garden.issuePrefix}/chats/juniper`;
  const otherHome = `/${river.issuePrefix}/chats/willow`;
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
    await expect(page).toHaveURL(/\/company\/settings$/);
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
      const invite = await api<{ token: string }>(page, "POST", `${root(garden)}/invites`, {
        allowedJoinTypes: "human", humanRole: "operator",
      });
      await api(registration, "POST", `/api/invites/${invite.token}/accept`, { requestType: "human" });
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
    await expect(more(page)).toBeVisible();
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

  await test.step("Adjacent Tasks and Inbox keep the default order despite other pin edits", async () => {
    await checkPageOrder(page);
  });

  await test.step("An installed organization switcher wins in both modes", async () => {
    await installSwitcher(page);
    // Start with a fresh browser so it has no pre-install list of plug-ins.
    await setMode(page, "regular");
    const fresh = await browser.newPage({ recordVideo: { dir: test.info().outputPath("switcher") } });
    try {
      await fresh.goto("/auth");
      await signIn(fresh, owner);
      await fresh.goto(`/${garden.issuePrefix}/issues`);
      const trigger = button(fresh, "All organizations");
      const second = fresh.getByText("Garden Studio · Second server", { exact: true });
      await trigger.click();
      await expect(second).toBeVisible();
      await picture(fresh, "regular-plugin");
      await setMode(fresh, "short");
      await fresh.reload();
      await expect(nav(fresh).getByRole("group", { name: "Pages", exact: true })).toBeVisible();
      await expect(trigger, "The short sidebar must not replace the installed organization switcher").toBeVisible();
      await trigger.click();
      await expect(second).toBeVisible();
      await expect(fresh.getByRole("button", { name: /organization switcher$/ })).toHaveCount(0);
      await picture(fresh, "short-plugin");
    } finally {
      await fresh.close();
    }
  });
});
