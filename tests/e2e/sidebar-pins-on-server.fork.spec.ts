import { expect, test, type Page } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

// The Smarts pins and their order belong to the person, not to one browser: what a person pins and moves
// in one browser shows after a reload and in another browser. New task, Tasks and Inbox are pins too.

// A new company, an agent, two browsers and two reloads: more than the default 60 seconds on a cold server.
test.setTimeout(150_000);

const nav = (page: Page) => page.getByRole("navigation", { name: "Workspace navigation" });
const handles = (page: Page) => nav(page).locator('button[aria-label^="Reorder pinned "]');
const pinned = (page: Page) => handles(page).evaluateAll(nodes =>
  nodes.map(node => node.getAttribute("aria-label")!.replace(/^Reorder pinned /, "")));

async function open(page: Page, prefix: string) {
  await page.goto(`/${prefix}/issues`);
  await expect(page.getByRole("button", { name: "More workspace pages" })).toBeVisible();
  await expect(handles(page).first()).toBeVisible();
}

async function pinFromMore(page: Page, label: string) {
  await page.getByRole("button", { name: "More workspace pages" }).click();
  await page.getByRole("button", { name: `Pin ${label}`, exact: true }).click();
  await page.keyboard.press("Escape");
}

/** Drags a pinned row's handle onto another row, as a person does with the mouse, so it lands right above it. */
async function moveAbove(page: Page, label: string, above: string) {
  const handle = nav(page).getByRole("button", { name: `Reorder pinned ${label}` });
  const target = nav(page).getByRole("button", { name: `Reorder pinned ${above}` });
  await handle.hover({ force: true });
  const from = (await handle.boundingBox())!;
  const to = (await target.boundingBox())!;
  await page.mouse.move(from.x + from.width / 2, from.y + from.height / 2);
  await page.mouse.down();
  await page.mouse.move(from.x + from.width / 2, from.y - 10, { steps: 5 });
  await page.mouse.move(to.x + to.width / 2, to.y + to.height / 2, { steps: 15 });
  await page.mouse.up();
}

test("pins and their order hold after a reload and in another browser, and Tasks and Inbox move like any pin", async ({ page, request, browser }) => {
  const f = await setup(request);
  const prefix = f.company.issuePrefix;
  const elsewhere = await browser.newContext({ baseURL: test.info().project.use.baseURL });
  const second = await elsewhere.newPage();
  try {
    await open(page, prefix);
    await expect.poll(() => pinned(page)).toEqual(["New task", "Tasks", "Inbox", "Plugins"]);

    await pinFromMore(page, "Routines");
    await moveAbove(page, "Routines", "New task");
    const moved = ["Routines", "New task", "Tasks", "Inbox", "Plugins"];
    await expect.poll(() => pinned(page)).toEqual(moved);
    const saved = () => request.get(`/api/companies/${f.company.id}/sidebar-preferences/me/navigation-pins`).then(json);
    await expect.poll(async () => (await saved()).pins).toEqual(["/routines", "new-task", "/issues", "/decisions", "/apps"]);

    await page.reload();
    await expect(handles(page).first()).toBeVisible();
    await expect.poll(() => pinned(page)).toEqual(moved);
    await open(second, prefix);
    await expect.poll(() => pinned(second)).toEqual(moved);

    const tasksRow = nav(page).locator(".design-sidebar-pinned-row", { has: page.getByRole("link", { name: "Tasks", exact: true }) });
    await tasksRow.hover();
    await tasksRow.getByRole("button", { name: "Unpin Tasks" }).click();
    await expect.poll(() => pinned(page)).toEqual(["Routines", "New task", "Inbox", "Plugins"]);
    await pinFromMore(page, "Tasks");
    await expect.poll(() => pinned(page)).toEqual(["Routines", "New task", "Inbox", "Plugins", "Tasks"]);
    await moveAbove(page, "Inbox", "New task");
    const edited = ["Routines", "Inbox", "New task", "Plugins", "Tasks"];
    await expect.poll(() => pinned(page)).toEqual(edited);
    await expect.poll(async () => (await saved()).pins).toEqual(["/routines", "/decisions", "new-task", "/apps", "/issues"]);

    await page.reload();
    await expect(handles(page).first()).toBeVisible();
    await expect.poll(() => pinned(page)).toEqual(edited);
    await open(second, prefix);
    await expect.poll(() => pinned(second)).toEqual(edited);
  } finally {
    await elsewhere.close();
    await f.restore();
  }
});

test("two open browsers that pin at the same moment keep both pins", async ({ page, request, browser }) => {
  const f = await setup(request);
  const prefix = f.company.issuePrefix;
  const elsewhere = await browser.newContext({ baseURL: test.info().project.use.baseURL });
  const second = await elsewhere.newPage();
  try {
    await open(page, prefix);
    await open(second, prefix);
    // Each browser opens More, then both pin at once: each change is made on the list its browser shows.
    for (const view of [page, second]) await view.getByRole("button", { name: "More workspace pages" }).click();
    await Promise.all([
      page.getByRole("button", { name: "Pin Routines", exact: true }).click(),
      second.getByRole("button", { name: "Pin Skills", exact: true }).click(),
    ]);
    const saved = () => request.get(`/api/companies/${f.company.id}/sidebar-preferences/me/navigation-pins`).then(json);
    // Before either save lands the server still answers null; read that as no pins, so the poll keeps polling.
    await expect.poll(async () => [...((await saved()).pins ?? [])].sort())
      .toEqual(["/apps", "/decisions", "/issues", "/routines", "/skills", "new-task"]);
    for (const view of [page, second]) {
      await view.reload();
      await expect(handles(view).first()).toBeVisible();
      await expect.poll(async () => [...await pinned(view)].sort()).toEqual(["Inbox", "New task", "Plugins", "Routines", "Skills", "Tasks"]);
    }
  } finally {
    await elsewhere.close();
    await f.restore();
  }
});

/** Pins that an older version kept in this browser: `count` of them, after nothing on the server. */
async function seedBrowserPins(page: Page, count: number) {
  const old = Array.from({ length: count }, (_, index) => `/old-page-${index}`);
  await page.addInitScript(value => localStorage.setItem("paperclip.coordinator.pinned-nav.v1:local-board", value), JSON.stringify(old));
  return old;
}

test("a browser's old pins are saved whole when they fit, with New task, Tasks and Inbox first", async ({ page, request }) => {
  const f = await setup(request);
  try {
    const old = await seedBrowserPins(page, 97);
    await open(page, f.company.issuePrefix);
    const saved = () => request.get(`/api/companies/${f.company.id}/sidebar-preferences/me/navigation-pins`).then(json);
    await expect.poll(async () => (await saved()).pins).toEqual(["new-task", "/issues", "/decisions", ...old]);
  } finally { await f.restore(); }
});

test("a browser's old pins that do not fit are not cut: nothing is saved until one is unpinned, then all the rest are", async ({ page, request }) => {
  const f = await setup(request);
  try {
    const old = await seedBrowserPins(page, 98);
    await open(page, f.company.issuePrefix);
    await expect(page.getByRole("alert")).toContainText("101 items are pinned");
    const saved = () => request.get(`/api/companies/${f.company.id}/sidebar-preferences/me/navigation-pins`).then(json);
    expect((await saved()).pins).toBeNull();
    const tasksRow = nav(page).locator(".design-sidebar-pinned-row", { has: page.getByRole("link", { name: "Tasks", exact: true }) });
    await tasksRow.hover();
    await tasksRow.getByRole("button", { name: "Unpin Tasks" }).click();
    await expect.poll(async () => (await saved()).pins).toEqual(["new-task", "/decisions", ...old]);
    await expect(page.getByRole("alert")).toHaveCount(0);
  } finally { await f.restore(); }
});
