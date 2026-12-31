import { expect, test, type APIRequestContext, type APIResponse } from "@playwright/test";

// More than one 500-row read of the old whole-project list, so a page that
// waits for all of them shows nothing while the later reads are held.
const TASK_COUNT = 620;

async function json(response: APIResponse) {
  // An assertion's title goes into the report, also when it passes, and an answer can hold a key.
  expect(response.ok(), `HTTP ${response.status()}`).toBe(true);
  return response.json();
}

async function createProject(request: APIRequestContext) {
  const company = await json(await request.post("/api/companies", { data: { name: "Paged project tasks" } }));
  const project = await json(await request.post(`/api/companies/${company.id}/projects`, { data: { name: "Many tasks", status: "in_progress" } }));
  const create = async (index: number) => json(await request.post(`/api/companies/${company.id}/issues`, { data: {
    projectId: project.id,
    title: index === 0 ? "Aardvark, the oldest task" : `Task ${String(index).padStart(3, "0")}`,
    status: index === 0 ? "in_review" : "backlog",
  } }));
  await create(0);
  const movingTask = await create(1);
  for (let index = 2; index < TASK_COUNT; index += 10) {
    await Promise.all(Array.from({ length: Math.min(10, TASK_COUNT - index) }, (_, offset) => create(index + offset)));
  }
  return { company, project, movingTask, route: `/${company.issuePrefix}/projects/${project.id}/issues` };
}

test("a large project's Tasks tab draws from its first page and still finds its oldest task", async ({ browser, page, request }) => {
  // This journey creates each of the 620 tasks through the server.
  test.setTimeout(300_000);
  const { company, project, movingTask, route } = await createProject(request);
  const rows = page.locator("[data-issue-row-id]");
  const oldest = page.getByText("Aardvark, the oldest task", { exact: true }).first();

  // Hold every read after the first page until the first rows are on screen.
  let release = () => {};
  let released = Promise.resolve();
  const hold = () => { released = new Promise<void>((resolve) => { release = resolve; }); };
  hold();
  let disconnect = false;
  let firstVisit = true;
  const isLaterPage = (url: URL) => url.pathname === `/api/companies/${company.id}/issues`
    && url.searchParams.get("projectId") === project.id
    && ((firstVisit && url.searchParams.get("sortField") === "id")
      || url.searchParams.has("afterId") || Number(url.searchParams.get("offset") ?? 0) > 0);
  const nextRead = (target = page) => target.waitForRequest((read) => isLaterPage(new URL(read.url())));
  await page.route(isLaterPage, async (held) => {
    await released;
    if (disconnect) return held.abort("connectionreset");
    await held.continue();
  });
  await page.goto(route);
  await expect(rows.first()).toBeVisible();
  await expect(rows).toHaveCount(100);
  await expect(oldest).toHaveCount(0);
  firstVisit = false;
  release();

  await test.step("scrolling reaches the last task", async () => {
    await expect(async () => {
      await rows.last().scrollIntoViewIfNeeded();
      await expect(oldest).toBeVisible({ timeout: 500 });
    }).toPass({ timeout: 60_000 });
    await expect(rows).toHaveCount(TASK_COUNT);
  });

  const sortByTitle = async (target = page, styleReady?: Promise<unknown>) => {
    const targetRows = target.locator("[data-issue-row-id]");
    hold();
    const laterRead = nextRead(target);
    await target.goto(route);
    await styleReady;
    await expect(targetRows.first()).toBeVisible();
    await target.getByTitle("Sort", { exact: true }).click();
    await target.getByRole("button", { name: "Title", exact: true }).click();
    await laterRead;
    await expect(target.locator('[data-slot="skeleton"]').first()).toBeVisible();
  };
  const newestFirst = async (target = page) => {
    const targetRows = target.locator("[data-issue-row-id]");
    await target.keyboard.press("Escape");
    await target.getByTitle("Sort", { exact: true }).click();
    const updated = target.getByRole("button", { name: /^Updated( ↑| ↓)?$/ });
    await updated.click();
    await updated.click();
    await target.keyboard.press("Escape");
    await expect(targetRows.first()).not.toContainText("Aardvark, the oldest task");
  };

  await test.step("the legacy list never shows a partial Title sort", async () => {
    const settings = "/api/instance/settings/experimental";
    const original = await json(await request.get(settings));
    const setStreamlined = async (enableStreamlinedUi: boolean) => {
      await json(await request.patch(settings, { data: { enableStreamlinedUi } }));
      expect((await json(await request.get(settings))).enableStreamlinedUi).toBe(enableStreamlinedUi);
    };
    // An existing browser keeps its instance settings across reloads. Open a
    // fresh one for the other style rather than racing that saved setting.
    const legacy = await browser.newPage();
    await legacy.route(isLaterPage, async (read) => { await released; await read.continue(); });
    const legacyRows = legacy.locator("[data-issue-row-id]");
    try {
      await setStreamlined(false);
      const legacyRead = legacy.waitForResponse((res) => {
        const params = new URL(res.url()).searchParams;
        return params.get("projectId") === project.id && params.get("view") === "compact";
      });
      await sortByTitle(legacy, legacyRead);
      expect.soft(await legacyRows.count(), "rows while the legacy Title sort is loading").toBe(0);
      release();
      await expect(legacyRows.first()).toContainText("Aardvark, the oldest task");
      await newestFirst(legacy);
    } finally {
      release();
      await legacy.close();
      await setStreamlined(original.enableStreamlinedUi);
    }
  });

  await test.step("a sort by title includes a task updated between pages", async () => {
    // Delay notifications from the real server: a later live refresh must not
    // be the only reason the task appears in the completed sort.
    let deliver!: () => void;
    const notifications = new Promise<void>((resolve) => { deliver = resolve; });
    await page.routeWebSocket("**/api/companies/*/events/ws", (socket) => {
      const server = socket.connectToServer();
      server.onMessage(async (message) => {
        await notifications;
        socket.send(message);
      });
    });
    try {
      await sortByTitle();
      expect.soft(await rows.count(), "rows while the Title sort is loading").toBe(0);
      await json(await request.patch(`/api/issues/${movingTask.id}`, { data: { description: "Updated during sort" } }));
      release();
      await expect(rows.first()).toContainText("Aardvark, the oldest task");
      expect.soft(await rows.nth(1).innerText()).toContain(movingTask.title);
    } finally {
      release();
      deliver();
    }
  });

  await test.step("a search looks at every task", async () => {
    await page.keyboard.press("Escape");
    const search = page.getByLabel("Search tasks", { exact: true });
    await search.fill("Aardvark");
    await expect(rows).toHaveCount(1);
    await expect(oldest).toBeVisible();
    await search.fill("");
    await expect(rows.nth(1)).toBeVisible();
  });

  await test.step("a status filter kept from the last visit looks at every task", async () => {
    await newestFirst();
    await page.getByTitle("Filter", { exact: true }).click();
    await page.getByRole("dialog", { name: "Filters" }).getByRole("checkbox", { name: "In Review" }).click();
    await expect(rows).toHaveCount(1);
    await expect(oldest).toBeVisible();
    // The only match is on a later page. Until that page is in, the list must not say that nothing matches.
    hold();
    const laterRead = nextRead();
    await page.reload();
    await laterRead;
    await expect(page.locator('[data-slot="skeleton"]').first()).toBeVisible();
    await expect(page.getByText("No tasks match the current filters or search.")).toHaveCount(0);
    disconnect = true;
    release();
    const retry = page.getByRole("button", { name: "Retry loading tasks" });
    await expect(retry).toBeVisible({ timeout: 60_000 });
    expect.soft(await page.getByText("No tasks match the current filters or search.").count()).toBe(0);
    disconnect = false;
    await retry.click();
    await expect(oldest).toBeVisible();
    await expect(rows).toHaveCount(1);
  });
});

for (const [device, width] of [["computer", 1440], ["phone", 390]] as const) {
  test(`a project with no tasks is empty on a ${device}`, async ({ page, request }) => {
    await page.setViewportSize({ width, height: 844 });
    const company = await json(await request.post("/api/companies", { data: { name: "Empty project tasks" } }));
    const project = await json(await request.post(`/api/companies/${company.id}/projects`, {
      data: { name: "Empty project", status: "in_progress" },
    }));
    await page.goto(`/${company.issuePrefix}/projects/${project.id}/issues`);
    await expect(page.getByText("No tasks match the current filters or search.")).toBeVisible();
    await expect(page.locator("[data-issue-row-id]")).toHaveCount(0);
    await expect(page.getByRole("button", { name: "Load more tasks" })).toHaveCount(0);
  });
}
