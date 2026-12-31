import fs from "node:fs";
import { randomUUID } from "node:crypto";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test, type APIRequestContext, type APIResponse, type Locator, type Page } from "@playwright/test";

test.setTimeout(120_000);

// One task short of a full read of the whole project: the next one needs a second read.
const TASK_COUNT = 499;
const OLDEST = "Aardvark, the oldest task";

async function json(response: APIResponse) {
  expect(response.ok(), `${response.status()} ${await response.text()}`).toBe(true);
  return response.json();
}

function testDatabase() {
  const config = JSON.parse(fs.readFileSync(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  return postgres(config.database.connectionString, { max: 1 });
}

/**
 * A project whose oldest task, on no first page, is another person's only one. The rows go straight into the
 * throwaway server's database: its API knows a single person and gives every task the present time.
 */
async function createProject(request: APIRequestContext, { tieNewest = false } = {}) {
  const company = await json(await request.post("/api/companies", { data: { name: "Whole project views" } }));
  const project = await json(await request.post(`/api/companies/${company.id}/projects`, { data: { name: "Many tasks", status: "in_progress" } }));
  const sql = testDatabase();
  try {
    const now = Date.now();
    await sql`insert into issues ${sql(Array.from({ length: TASK_COUNT }, (_, age) => {
      const oldest = age === TASK_COUNT - 1;
      const time = new Date(now - ((tieNewest && age === 0 ? 1 : age) + 5) * 60_000);
      return {
        id: randomUUID(), company_id: company.id, project_id: project.id, status: "backlog", priority: "medium",
        title: oldest ? OLDEST : `Task ${String(age).padStart(3, "0")}`,
        created_by_user_id: oldest ? "other-person" : "local-board",
        issue_number: TASK_COUNT - age, identifier: `${company.issuePrefix}-${TASK_COUNT - age}`,
        created_at: time, updated_at: time,
      };
    }))}`;
    await sql`update companies set issue_counter = ${TASK_COUNT} where id = ${company.id}`;
  } finally { await sql.end(); }
  return { company, project, route: `/${company.issuePrefix}/projects/${project.id}/issues` };
}

type ReadFilter = (params: URLSearchParams) => boolean;
const isListRead = (projectId: string, matches: ReadFilter) => (url: URL) => url.pathname.endsWith("/issues")
  && url.searchParams.get("projectId") === projectId && matches(url.searchParams);

/** Holds the project's list reads that `matches` picks until the returned function is called. */
async function holdReads(page: Page, projectId: string, matches: ReadFilter) {
  let release!: () => void;
  const released = new Promise<void>((resolve) => { release = resolve; });
  await page.route(isListRead(projectId, matches), async (read) => {
    await released;
    await read.continue();
  });
  return release;
}

const rowIds = (page: Page) => page.locator("[data-issue-row-id]")
  .evaluateAll((rows) => rows.map((row) => row.getAttribute("data-issue-row-id")));

const nextPaint = (page: Page) => page.evaluate(() => new Promise((drawn) => requestAnimationFrame(() => requestAnimationFrame(drawn))));

/** Where a row stands once the rows around it have their drawn height; rows off screen only have an estimated one. */
async function placeOf(page: Page, row: Locator) {
  let place = await row.boundingBox();
  await expect(async () => {
    const previous = place;
    await nextPaint(page);
    place = await row.boundingBox();
    expect(place).toEqual(previous);
  }).toPass();
  return place;
}

for (const [style, enableStreamlinedUi] of [["current", true], ["old-style", false]] as const) {
  test.describe(`the ${style} task list`, () => {
    let original: boolean;
    const settings = "/api/instance/settings/experimental";
    test.beforeEach(async ({ request }) => {
      original = (await json(await request.get(settings))).enableStreamlinedUi;
      await json(await request.patch(settings, { data: { enableStreamlinedUi } }));
    });
    test.afterEach(async ({ request }) => {
      await json(await request.patch(settings, { data: { enableStreamlinedUi: original } }));
    });

    test("a menu opened before the project's short name is drawn in place of its id stays open", async ({ page, request }) => {
      const { company, route } = await createProject(request);
      const shortRoute = `/${company.issuePrefix}/projects/many-tasks/issues`;
      // A busy computer draws a new address long after it is set. A click as it is set always comes before.
      await page.addInitScript((address) => {
        const { navigation } = window as unknown as { navigation: EventTarget };
        navigation.addEventListener("currententrychange", function open() {
          if (location.pathname !== address) return;
          navigation.removeEventListener("currententrychange", open);
          document.querySelector<HTMLElement>('[title="Sort"]')?.click();
        });
      }, shortRoute);
      // The page reads the project by its short name as it draws the new address; the focus could move a frame later.
      const drawn = page.waitForRequest((read) => new URL(read.url()).pathname === "/api/projects/many-tasks");
      await page.goto(route);
      await drawn;
      await nextPaint(page);
      const byTitle = page.getByRole("button", { name: /^Title( ↑| ↓)?$/ });
      await expect(byTitle, "the Sort menu once the new address is drawn").toBeVisible();
      await byTitle.click();
      await expect(page.locator("[data-issue-row-id]").first()).toContainText(OLDEST);
      await expect(byTitle).toBeVisible();
    });

    test("the Creator filter offers a person whose only task is on a later page", async ({ page, request }) => {
      const { project, route } = await createProject(request);
      const rows = page.locator("[data-issue-row-id]");
      await page.goto(route);
      await expect(rows).toHaveCount(100);
      const newestFirst = await rowIds(page);

      const releaseWholeRead = await holdReads(page, project.id, (params) => params.get("sortField") === "id");
      await page.getByTitle("Filter", { exact: true }).click();
      const menu = page.getByRole("dialog", { name: "Filters" });
      // Until every task is read, the menu says that people can still be missing.
      await expect.soft(menu.getByText("Loading more creators…")).toBeVisible();
      releaseWholeRead();
      const creators = menu.locator('[data-filter-options="creators"]');
      const otherPerson = creators.getByRole("button", { name: "other", exact: true });
      await expect(otherPerson).toBeVisible();
      await expect(menu.getByText("Loading more creators…")).toHaveCount(0);
      expect(await rowIds(page), "the newest-first rows after the menu read every task").toEqual(newestFirst);

      await otherPerson.click();
      await expect(rows).toHaveCount(1);
      await expect(rows).toContainText(OLDEST);
    });

    test("a failed whole refresh keeps creators from both the old list and the new page", async ({ page, request }) => {
      const { company, project, route } = await createProject(request);
      const moving = await json(await request.post(`/api/companies/${company.id}/issues`, {
        data: { title: "New arrival", status: "backlog" },
      }));
      const sql = testDatabase();
      try {
        await sql`update issues set created_by_user_id = 'fresh-person' where id = ${moving.id}`;
      } finally { await sql.end(); }

      const rows = page.locator("[data-issue-row-id]");
      await page.goto(route);
      await expect(rows).toHaveCount(100);
      const filter = page.getByTitle("Filter", { exact: true });
      const menu = page.getByRole("dialog", { name: "Filters" });
      const other = menu.getByRole("button", { name: "other", exact: true });
      await filter.click();
      await expect(other).toBeVisible();
      await page.keyboard.press("Escape");
      const sort = page.getByTitle("Sort", { exact: true });
      await sort.click();
      await page.getByRole("button", { name: "Title", exact: true }).click();
      await page.keyboard.press("Escape");
      await expect(rows.first()).toContainText(OLDEST);

      const laterRead = isListRead(project.id, (params) => params.has("afterId"));
      await page.route(laterRead, (read) => read.abort("connectionreset"));
      await json(await request.patch(`/api/issues/${moving.id}`, { data: { projectId: project.id } }));
      await expect(page.getByRole("button", { name: "Retry loading tasks" })).toBeVisible({ timeout: 60_000 });
      await sort.click();
      const updated = page.getByRole("button", { name: /^Updated( ↑| ↓)?$/ });
      await updated.click();
      await updated.click();
      await page.keyboard.press("Escape");
      await expect(rows.first()).toContainText(moving.title);

      await filter.click();
      await expect(other).toBeVisible();
      const search = menu.getByPlaceholder("Search creators...");
      await search.fill("fresh");
      const fresh = menu.getByRole("button", { name: "fresh", exact: true });
      const warning = menu.getByText("Couldn’t load every creator.");
      await expect.soft(fresh).toBeVisible();
      await search.fill("unknown creator");
      await expect.soft(menu.getByText("No creators match.")).toHaveCount(0);
      await expect(warning).toBeVisible();
      await page.unroute(laterRead);
      await menu.getByRole("button", { name: "Retry", exact: true }).click();
      await expect(warning).toHaveCount(0);
      await expect(menu.getByText("No creators match.")).toBeVisible();
      await search.fill("fresh");
      await fresh.click();
      await expect(rows).toHaveCount(1);
      await expect(rows).toContainText(moving.title);
    });

    test("a matching status filter preserves newest-first order for tied times", async ({ page, request }) => {
      const { route } = await createProject(request, { tieNewest: true });
      await page.goto(route);
      await expect(page.locator("[data-issue-row-id]")).toHaveCount(100);
      const firstPair = async () => (await rowIds(page)).slice(0, 2);
      const newest = await firstPair();
      expect(newest[0]! > newest[1]!).toBe(true);

      await page.getByTitle("Filter", { exact: true }).click();
      const menu = page.getByRole("dialog", { name: "Filters" });
      await expect(menu.getByRole("button", { name: "other", exact: true })).toBeVisible();
      const backlog = menu.getByRole("checkbox", { name: "Backlog" });
      await backlog.click();
      await expect(backlog).toBeChecked();
      await nextPaint(page);
      expect.soft(await firstPair(), "all tasks match Backlog").toEqual(newest);
      await backlog.click();
      await expect(backlog).not.toBeChecked();
      await nextPaint(page);
      expect(await firstPair(), "filter cleared").toEqual(newest);
    });

    test("a sorted, scrolled list keeps its rows and place while a new task needs one more read", async ({ page, request }) => {
      const { company, project, route } = await createProject(request);
      const rows = page.locator("[data-issue-row-id]");
      await page.goto(route);
      await expect(rows).toHaveCount(100);
      await page.getByTitle("Sort", { exact: true }).click();
      await page.getByRole("button", { name: "Title", exact: true }).click();
      await page.keyboard.press("Escape");
      await expect(rows.first()).toContainText(OLDEST);
      await expect(async () => {
        await rows.last().scrollIntoViewIfNeeded();
        await expect(rows).toHaveCount(TASK_COUNT, { timeout: 500 });
      }).toPass({ timeout: 60_000 });
      const reading = rows.filter({ hasText: "Task 150" });
      await reading.scrollIntoViewIfNeeded();
      const place = await placeOf(page, reading);

      const needsSecondRead: ReadFilter = (params) => params.has("afterId");
      const releaseSecondRead = await holdReads(page, project.id, needsSecondRead);
      const secondRead = page.waitForRequest((read) => isListRead(project.id, needsSecondRead)(new URL(read.url())), { timeout: 60_000 });
      await json(await request.post(`/api/companies/${company.id}/issues`, { data: { projectId: project.id, title: "Zebra, the newest task", status: "backlog" } }));
      // The refresh has read its first 500 tasks and still needs the last one.
      await secondRead;
      await nextPaint(page);
      expect.soft(await rows.count(), "rows while the refresh is incomplete").toBe(TASK_COUNT);
      expect.soft(await page.locator('[data-slot="skeleton"]').count(), "loading rows while the refresh is incomplete").toBe(0);
      releaseSecondRead();

      // The refreshed list has one row more than it has drawn.
      const more = page.getByRole("button", { name: "Load more tasks" });
      await expect(more).toBeVisible();
      await nextPaint(page);
      expect(await rows.count(), "rows after the refresh").toBe(TASK_COUNT);
      expect(await placeOf(page, reading), "the place of the task being read").toEqual(place);
      // Scrolling to the button loads the last row and can remove the button before a click.
      await more.scrollIntoViewIfNeeded();
      await expect(rows).toHaveCount(TASK_COUNT + 1);
      await expect(rows.first()).toContainText(OLDEST);
      await expect(rows.last()).toContainText("Zebra, the newest task");
    });
  });
}
