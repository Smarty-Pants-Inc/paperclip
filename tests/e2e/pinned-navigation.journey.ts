import { expect, test, type APIResponse } from "@playwright/test";

async function json(response: APIResponse) {
  expect(response.ok(), `${response.url()}: ${response.status()}`).toBe(true);
  return response.json();
}

test("first sign-in imports only my pins, one company at a time; server order wins thereafter", async ({ page, request, browser }) => {
  const company = async (name: string) => {
    const { id, issuePrefix } = await json(await request.post("/api/companies", { data: { name } }));
    const root = `/api/companies/${id}`;
    await json(await request.put(`${root}/workspace-preferences/me`, { data: { coordinatorWorkspaceEnabled: true } }));
    const project = await json(await request.post(`${root}/projects`, { data: { name, status: "planned" } }));
    return { url: `/${issuePrefix}/issues`, prefs: `${root}/sidebar-preferences/me`, pin: `project:${id}:${project.id}` };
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
