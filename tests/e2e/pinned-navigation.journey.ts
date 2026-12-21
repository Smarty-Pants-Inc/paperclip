import { expect, test, type APIRequestContext, type APIResponse, type Page, type Response } from "@playwright/test";

async function json(response: APIResponse | Response) {
  expect(response.ok(), `${response.url()}: ${response.status()}`).toBe(true);
  return response.json();
}

async function workspace(request: APIRequestContext, name: string, coordinatorWorkspaceEnabled = true) {
  const { id, issuePrefix } = await json(await request.post("/api/companies", { data: { name } }));
  const root = `/api/companies/${id}`;
  await json(await request.put(`${root}/workspace-preferences/me`, { data: { coordinatorWorkspaceEnabled } }));
  return { id, root, url: `/${issuePrefix}/issues`, prefs: `${root}/sidebar-preferences/me` };
}

test("two browsers adding different pins keep both edits after reload", async ({ page, browser, request }) => {
  const { url, prefs } = await workspace(request, "Concurrent pins");
  const pin = async (tab: Page, name: string) => {
    await tab.getByRole("button", { name: "More workspace pages" }).click();
    const saved = tab.waitForResponse(r => r.url().endsWith(prefs) && r.request().method() === "PUT" && r.ok());
    await tab.getByRole("button", { name: `Pin ${name}`, exact: true }).click();
    await saved;
    await tab.keyboard.press("Escape");
  };
  const other = await browser.newPage();
  try {
    await page.goto(url);
    await other.goto(new URL(url, page.url()).href);
    for (const tab of [page, other]) {
      await expect(tab.getByRole("button", { name: "Reorder pinned Plugins" })).toBeVisible();
    }
    await pin(page, "Search");
    await expect(other.getByRole("button", { name: "Reorder pinned Search" })).toHaveCount(0);
    const conflict = other.waitForResponse(r => r.url().endsWith(prefs) && r.status() === 409);
    await pin(other, "Projects");
    expect((await (await conflict).json()).pinnedNavigation).toEqual(["new-task", "/issues", "/decisions", "/apps", "/search"]);
    const missing = await request.put(prefs, { data: { expectedUserId: "local-board", pinnedNavigation: [] } });
    expect(missing.status()).toBe(400);
    await Promise.all([page.reload(), other.reload()]);
    for (const tab of [page, other]) {
      await expect(tab.locator(".design-sidebar-pinned-row a")).toHaveText(["Tasks", "Inbox", "Plugins", "Search", "Projects"]);
    }
  } finally {
    await other.close();
  }
});

test("a failed pin read leaves the main pages usable but not editable", async ({ page, request }) => {
  const { url, prefs } = await workspace(request, "Read failure");
  const writes: string[] = [];
  await page.route(`**${prefs}`, route => {
    if (route.request().method() === "GET") return route.abort("blockedbyclient");
    writes.push(route.request().method());
    return route.continue();
  });
  await page.goto(url);
  const sidebar = page.locator("aside.coordinator-sidebar");
  await expect(sidebar.getByRole("alert")).toContainText("Couldn’t load pinned items");
  for (const name of ["Tasks", "Inbox", "Plugins"]) await expect(sidebar.getByRole("link", { name, exact: true })).toBeVisible();
  await expect(sidebar.locator('button[aria-label^="Reorder pinned "], button[aria-label^="Unpin "]')).toHaveCount(0);
  await sidebar.getByRole("button", { name: "More workspace pages" }).click();
  await expect(page.getByRole("button", { name: "Pin Search", exact: true })).toBeDisabled();
  await page.keyboard.press("Escape");
  await sidebar.getByRole("button", { name: "New task", exact: true }).first().click();
  await expect(page.getByRole("dialog", { name: "New task", exact: true })).toBeVisible();
  expect(writes).toEqual([]);
  expect((await json(await request.get(prefs))).pinnedNavigation).toBeNull();
});

test("a failed first read on a warm reload shows the cached pins read-only", async ({ page, request }) => {
  const { id, url, prefs } = await workspace(request, "Warm read failure");
  const cached = ["/projects", "/search"];
  await json(await request.put(prefs, { data: { expectedUserId: "local-board", expectedPinnedNavigation: null, pinnedNavigation: cached } }));
  const sidebar = page.locator("aside.coordinator-sidebar");
  const links = sidebar.locator(".design-sidebar-pinned-row a");
  await page.goto(url);
  await expect(links).toHaveText(["Projects", "Search"]);
  await expect(sidebar.getByRole("button", { name: "Reorder pinned Projects" })).toBeVisible();
  const cacheKey = `paperclip.coordinator.pins:${id}:local-board`;
  await expect.poll(() => page.evaluate(key => localStorage.getItem(key), cacheKey)).toBe(JSON.stringify(cached));
  // Caches of another account and of another company sit in the same browser. Neither may show.
  const foreign = [`paperclip.coordinator.pins:${id}:other`, "paperclip.coordinator.pins:00000000-0000-4000-8000-000000000000:local-board"];
  await page.evaluate(keys => keys.forEach(key => localStorage.setItem(key, '["/apps"]')), foreign);
  const writes: string[] = [];
  await page.route(`**${prefs}`, route => {
    if (route.request().method() === "GET") return route.abort("blockedbyclient");
    writes.push(route.request().method());
    return route.continue();
  });
  await page.reload();
  await expect(sidebar.getByRole("alert")).toContainText("Couldn’t load pinned items");
  await expect(links).toHaveText(["Projects", "Search"]);
  await expect(sidebar.locator('button[aria-label^="Reorder pinned "], button[aria-label^="Unpin "]')).toHaveCount(0);
  await sidebar.getByRole("button", { name: "More workspace pages" }).click();
  await expect(page.getByRole("button", { name: "Pin Tasks", exact: true })).toBeDisabled();
  await page.keyboard.press("Escape");
  expect(writes).toEqual([]);
  expect(await page.evaluate(keys => keys.map(key => localStorage.getItem(key)), [cacheKey, ...foreign])).toEqual([JSON.stringify(cached), '["/apps"]', '["/apps"]']);
});

test("a failed cross-tab refetch keeps the last saved order visible and read-only", async ({ page, request }) => {
  const { url, prefs } = await workspace(request, "Saved navigation");
  await json(await request.put(prefs, { data: { expectedUserId: "local-board", expectedPinnedNavigation: null, pinnedNavigation: ["/projects", "/search"] } }));
  const sidebar = page.locator("aside.coordinator-sidebar");
  const links = sidebar.locator(".design-sidebar-pinned-row a");
  await page.goto(url);
  await expect(links).toHaveText(["Projects", "Search"]);
  await expect(sidebar.getByRole("button", { name: "Reorder pinned Search" })).toBeVisible();

  const other = await page.context().newPage();
  try {
    await other.goto(url);
    const unpin = other.getByRole("button", { name: "Unpin Search", exact: true });
    await unpin.locator("..").hover();
    await page.route(`**${prefs}`, route => route.request().method() === "GET" ? route.abort("blockedbyclient") : route.continue());
    const saved = other.waitForResponse(r => r.url().endsWith(prefs) && r.request().method() === "PUT");
    await unpin.click();
    expect((await json(await saved)).pinnedNavigation).toEqual(["/projects"]);
    await expect(sidebar.getByRole("alert")).toContainText("Couldn’t load pinned items");
    await expect(links).toHaveText(["Projects", "Search"]);
    await expect(sidebar.locator('button[aria-label^="Reorder pinned "], button[aria-label^="Unpin "]')).toHaveCount(0);
    await page.unroute(`**${prefs}`);
    await page.reload();
    await expect(links).toHaveText(["Projects"]);
    await expect(sidebar.getByRole("button", { name: "Reorder pinned Projects" })).toBeVisible();
  } finally {
    await other.close();
  }
});

test("only this account’s cached pins appear before the server replaces them", async ({ page, request }) => {
  const { id, url, prefs } = await workspace(request, "Warm navigation");
  const save = async (pinnedNavigation: string[], expectedPinnedNavigation: string[] | null) =>
    json(await request.put(prefs, { data: { expectedUserId: "local-board", expectedPinnedNavigation, pinnedNavigation } }));
  const original = ["/decisions", "/issues", "/projects"];
  await save(original, null);
  await page.goto(url);
  const sidebar = page.locator("aside.coordinator-sidebar");
  await expect(sidebar.getByRole("button", { name: "Reorder pinned Projects" })).toBeVisible();
  await page.evaluate(company => localStorage.setItem(`paperclip.coordinator.pins:${company}:other`, '["/apps"]'), id);
  await save(["/search"], original);
  let release!: () => void;
  const hold = new Promise<void>(resolve => { release = resolve; });
  await page.route(`**${prefs}`, async route => { await hold; await route.continue(); });
  const reading = page.waitForRequest(r => r.url().endsWith(prefs));
  try {
    await page.reload({ waitUntil: "domcontentloaded" });
    await reading;
    const links = sidebar.locator(".design-sidebar-pinned-row a");
    await expect(links).toHaveText(["Inbox", "Tasks", "Projects"]);
    await expect(sidebar.locator('button[aria-label^="Reorder pinned "]')).toHaveCount(0);
  } finally {
    release();
  }
  await expect(sidebar.getByRole("button", { name: "Reorder pinned Search" })).toBeVisible();
  await expect(sidebar.locator(".design-sidebar-pinned-row a")).toHaveText(["Search"]);
});

test("first sign-in imports only my pins, one company at a time; server order wins thereafter", async ({ page, request, browser }) => {
  const company = async (name: string) => {
    const { id, root, url, prefs } = await workspace(request, name);
    const project = await json(await request.post(`${root}/projects`, { data: { name, status: "planned" } }));
    return { url, prefs, pin: `project:${id}:${project.id}` };
  };
  const a = await company("First project");
  const b = await company("Second project");
  const read = async (path: string) => json(await request.get(path));
  const legacy = JSON.stringify(["/search", b.pin, "/projects", a.pin]);
  // Seed the pre-upgrade browser before the app's first session read.
  await page.goto("/api/health");
  await page.evaluate(value => {
    localStorage.removeItem("paperclip:browser-data-owner");
    localStorage.setItem("paperclip.coordinator.pinned-nav.v1:local-board", value);
    localStorage.setItem("paperclip.coordinator.pinned-nav.v1:other", value);
    sessionStorage.setItem("paperclip.coordinator.pinned-nav.v1:local-board", value);
    localStorage.setItem("paperclip:issue-draft", "unsent");
  }, legacy);
  const sidebar = page.locator("aside.coordinator-sidebar");
  const handle = (name: string) => sidebar.getByRole("button", { name: `Reorder pinned ${name}`, exact: true });
  await page.goto(a.url);
  await expect(handle("First project")).toBeVisible();
  const defaults = ["new-task", "/issues", "/decisions"];
  const first = await read(a.prefs);
  expect(first.pinnedNavigation).toEqual([...defaults, "/search", "/projects", a.pin]);
  expect((await read(b.prefs)).pinnedNavigation).toBeNull();
  expect(await page.evaluate(() => [
    localStorage.getItem("paperclip.coordinator.pinned-nav.v1:local-board"),
    localStorage.getItem("paperclip.coordinator.pinned-nav.v1:other"),
    sessionStorage.getItem("paperclip.coordinator.pinned-nav.v1:local-board"),
    localStorage.getItem("paperclip:issue-draft"),
  ])).toEqual([legacy, null, null, null]);
  await page.goto(b.url);
  await expect(handle("Second project")).toBeVisible();
  expect((await read(b.prefs)).pinnedNavigation).toEqual([...defaults, "/search", b.pin, "/projects"]);
  expect(await read(a.prefs)).toEqual(first);

  const saved = () => page.waitForResponse(r => r.url().endsWith(b.prefs) && r.request().method() === "PUT");
  const inbox = handle("Inbox");
  await inbox.locator("..").hover();
  await inbox.hover();
  const target = await handle("Tasks").boundingBox();
  if (!target) throw new Error("Tasks drag handle is missing");
  const moved = saved();
  await page.mouse.down();
  await page.mouse.move(target.x + target.width / 2, target.y + target.height / 2, { steps: 12 });
  await page.mouse.up();
  expect((await json(await moved)).pinnedNavigation).toEqual(["new-task", "/decisions", "/issues", "/search", b.pin, "/projects"]);
  await handle("New task").locator("..").hover();
  const unpinned = saved();
  await sidebar.getByRole("button", { name: "Unpin New task", exact: true }).click();
  await json(await unpinned);
  await page.reload();
  await expect(handle("Second project")).toBeVisible();
  await expect(handle("New task")).toHaveCount(0);
  await sidebar.getByRole("button", { name: "More workspace pages" }).click();
  await expect(page.getByRole("button", { name: "Pin New task", exact: true })).toBeVisible();

  const fresh = await browser.newPage();
  try {
    await fresh.goto(new URL(b.url, page.url()).href);
    const handles = fresh.locator('aside.coordinator-sidebar button[aria-label^="Reorder pinned "]');
    await expect(handles).toHaveCount(5);
    expect(await handles.evaluateAll(nodes => nodes.map(node => node.ariaLabel))).toEqual(
      ["Inbox", "Tasks", "Search", "Second project", "Projects"].map(name => `Reorder pinned ${name}`),
    );
  } finally {
    await fresh.close();
  }
});

test("Classic navigation never imports legacy browser pins on first load", async ({ page, request }) => {
  const original = await json(await request.get("/api/workspace-preferences/me"));
  const { root, url, prefs } = await workspace(request, "Classic navigation", false);
  try {
    await page.goto("/api/health");
    await page.evaluate(() => localStorage.setItem("paperclip.coordinator.pinned-nav.v1:local-board", JSON.stringify(["/search", "/projects"])));
    const writes: string[] = [];
    await page.route(`**${prefs}`, route => {
      const method = route.request().method();
      if (method !== "GET") writes.push(method);
      return route.continue();
    });
    await page.goto(url);
    await expect(page.getByRole("navigation").getByRole("button", { name: "New Task", exact: true })).toBeVisible();
    await page.waitForLoadState("networkidle");
    expect(writes).toEqual([]);
    expect((await json(await request.get(prefs))).pinnedNavigation).toBeNull();
  } finally {
    await request.put(`${root}/workspace-preferences/me`, { data: { coordinatorWorkspaceEnabled: original.coordinatorWorkspaceEnabled } });
  }
});

test("Classic navigation keeps the Agents list Pin working across a reload, after the old browser list", async ({ page, request }) => {
  const original = await json(await request.get("/api/workspace-preferences/me"));
  const { id, root, url, prefs } = await workspace(request, "Classic agent pin", false);
  try {
    const agent = await json(await request.post(`${root}/agents`, { data: {
      name: "Classic pin fixture", adapterType: "process", adapterConfig: { command: process.execPath, args: [] },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    } }));
    await page.goto("/api/health");
    await page.evaluate(() => localStorage.setItem("paperclip.coordinator.pinned-nav.v1:local-board", JSON.stringify(["/search", "/projects"])));
    const writes: string[] = [];
    await page.route(`**${prefs}`, route => {
      const method = route.request().method();
      if (method !== "GET") writes.push(method);
      return route.continue();
    });
    await page.goto(url.replace(/issues$/, "agents/all"));
    const pin = page.getByRole("button", { name: "Pin Classic pin fixture", exact: true });
    await expect(pin).toBeEnabled();
    await page.waitForLoadState("networkidle");
    expect(writes).toEqual([]);
    await expect(pin).toBeEnabled();
    const saved = page.waitForResponse(r => r.url().endsWith(prefs) && r.request().method() === "PUT" && r.ok());
    await pin.click();
    await saved;
    await page.reload();
    await expect(page.getByRole("button", { name: "Unpin Classic pin fixture", exact: true })).toBeVisible();
    // The first explicit edit keeps the old browser list and its order, for this company only.
    expect((await json(await request.get(prefs))).pinnedNavigation).toEqual(
      ["new-task", "/issues", "/decisions", "/search", "/projects", `agent-chat:${id}:${agent.id}`]);
    // Then the person switches to the coordinator sidebar: the old pins are still there.
    await page.goto(url.replace(/issues$/, "company/settings/instance/experimental"));
    await page.getByRole("switch", { name: "Enable classic workspace" }).click();
    await page.getByText("Back to app", { exact: true }).click();
    await expect(page.locator("aside.coordinator-sidebar .design-sidebar-pinned-row a")).toHaveText(["Tasks", "Inbox", "Search", "Projects"]);
    await page.waitForLoadState("networkidle");
    // One save for the whole journey: the first load and the switch import nothing.
    expect(writes).toEqual(["PUT"]);
  } finally {
    await request.put(`${root}/workspace-preferences/me`, { data: { coordinatorWorkspaceEnabled: original.coordinatorWorkspaceEnabled } });
  }
});
