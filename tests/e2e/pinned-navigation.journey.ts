import { expect, test, type APIRequestContext, type APIResponse, type Response } from "@playwright/test";

async function json(response: APIResponse | Response) {
  expect(response.ok(), `${response.url()}: ${response.status()}`).toBe(true);
  return response.json();
}

async function workspace(request: APIRequestContext, name: string) {
  const { id, issuePrefix } = await json(await request.post("/api/companies", { data: { name } }));
  const root = `/api/companies/${id}`;
  await json(await request.put(`${root}/workspace-preferences/me`, { data: { coordinatorWorkspaceEnabled: true } }));
  return { id, root, url: `/${issuePrefix}/issues`, prefs: `${root}/sidebar-preferences/me` };
}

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

test("a failed cross-tab refetch keeps the last saved order visible and read-only", async ({ page, request }) => {
  const { url, prefs } = await workspace(request, "Saved navigation");
  await json(await request.put(prefs, { data: { expectedUserId: "local-board", pinnedNavigation: ["/projects", "/search"] } }));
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
  const save = async (pinnedNavigation: string[]) => json(await request.put(prefs, { data: { expectedUserId: "local-board", pinnedNavigation } }));
  await save(["/decisions", "/issues", "/projects"]);
  await page.goto(url);
  const sidebar = page.locator("aside.coordinator-sidebar");
  await expect(sidebar.getByRole("button", { name: "Reorder pinned Projects" })).toBeVisible();
  await page.evaluate(company => localStorage.setItem(`paperclip.coordinator.pins:${company}:other`, '["/apps"]'), id);
  await save(["/search"]);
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
