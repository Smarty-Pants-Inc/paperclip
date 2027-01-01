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
  // An assertion's title goes into the report, also when it passes, and an answer can hold a key.
  expect(response.ok(), `HTTP ${response.status()}`).toBe(true);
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
async function createProject(request: APIRequestContext, { tieNewest = false, taskCount = TASK_COUNT } = {}) {
  const company = await json(await request.post("/api/companies", { data: { name: "Whole project views" } }));
  const project = await json(await request.post(`/api/companies/${company.id}/projects`, { data: { name: "Many tasks", status: "in_progress" } }));
  const sql = testDatabase();
  try {
    const now = Date.now();
    await sql`insert into issues ${sql(Array.from({ length: taskCount }, (_, age) => {
      const oldest = age === taskCount - 1;
      const time = new Date(now - ((tieNewest && age === 0 ? 1 : age) + 5) * 60_000);
      return {
        id: randomUUID(), company_id: company.id, project_id: project.id, status: "backlog", priority: "medium",
        title: oldest ? OLDEST : `Task ${String(age).padStart(3, "0")}`,
        created_by_user_id: oldest ? "other-person" : "local-board",
        issue_number: taskCount - age, identifier: `${company.issuePrefix}-${taskCount - age}`,
        created_at: time, updated_at: time,
      };
    }))}`;
    await sql`update companies set issue_counter = ${taskCount} where id = ${company.id}`;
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


function taskRow(page: Page, title: string) {
  return page.locator("[data-issue-row-id]").filter({ hasText: title });
}

async function showColumn(page: Page, name: string) {
  await page.getByTitle("Columns", { exact: true }).click();
  const option = page.getByRole("menuitemcheckbox", { name: new RegExp(name, "i") });
  if (await option.getAttribute("aria-checked") !== "true") await option.click();
  await page.keyboard.press("Escape");
}

async function createAgent(request: APIRequestContext, companyId: string) {
  return json(await request.post(`/api/companies/${companyId}/agents`, { data: {
    name: "Test agent", role: "engineer", adapterType: "process", adapterConfig: { command: "/usr/bin/true" },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
  } }));
}

async function withOldParent(request: APIRequestContext) {
  const fixture = await createProject(request);
  const sql = testDatabase();
  try {
    // Beyond the first 100, but within the full list's initial 250 rendered rows.
    const [parent] = await sql`select id, identifier from issues where project_id = ${fixture.project.id} and title = 'Task 150'`;
    await sql`update issues set parent_id = ${parent.id}, title = 'Needle child'
      where project_id = ${fixture.project.id} and title = 'Task 001'`;
    return { ...fixture, identifier: parent.identifier as string, parentId: parent.id as string };
  } finally { await sql.end(); }
}


test("compact and index keep the full list's responsible users and exclude another user's dashboard", async ({ request }) => {
  const { company, project } = await createProject(request);
  const sql = testDatabase();
  try {
    await sql`update issues set responsible_user_id = 'local-board' where project_id = ${project.id} and title = 'Task 001'`;
    await sql`update issues set project_id = null, origin_kind = 'responsibility_dashboard',
      responsible_user_id = 'other-person', origin_id = 'other-person'
      where project_id = ${project.id} and title = 'Task 002'`;
  } finally { await sql.end(); }
  const path = `/api/companies/${company.id}/issues?limit=500`;
  const owners = async (view: string) => {
    const rows: { id: string; title: string; responsibleUserId: string | null }[] = await json(await request.get(path + view));
    expect(rows.some((row) => row.title === "Task 002")).toBe(false);
    expect(rows.find((row) => row.title === "Task 001")?.responsibleUserId).toBe("local-board");
    return new Map(rows.map((row) => [row.id, row.responsibleUserId]));
  };
  const full = await owners("");
  expect(await owners("&view=compact")).toEqual(full);
  expect(await owners("&view=index")).toEqual(full);
});

test("another company gets none of a project's tasks, from the server or in a page that was open on them", async ({ page, playwright, request, baseURL }) => {
  const first = await createProject(request);
  const second = await createProject(request);
  const sql = testDatabase();
  try {
    await sql`update issues set title = 'Second ' || title where project_id = ${second.project.id}`;
  } finally { await sql.end(); }

  const agent = await createAgent(request, second.company.id);
  const { token } = await json(await request.post(`/api/agents/${agent.id}/keys`, { data: { name: "scope" } }));
  const other = await playwright.request.newContext({ baseURL, extraHTTPHeaders: { authorization: `Bearer ${token}` } });
  try {
    for (const view of ["", "&view=compact", "&view=index"]) {
      const list = (companyId: string, projectId: string) =>
        other.get(`/api/companies/${companyId}/issues?limit=500&projectId=${projectId}${view}`);
      const own = await list(second.company.id, second.project.id);
      expect((await json(own)).length).toBe(TASK_COUNT);
      expect((await list(first.company.id, first.project.id)).status()).toBe(403);
      const crossed = await list(second.company.id, first.project.id);
      if (crossed.ok()) expect(await crossed.json()).toEqual([]);
      else expect([403, 404]).toContain(crossed.status());
    }
  } finally { await other.dispose(); }

  await page.goto(first.route);
  await expect(taskRow(page, "Task 001")).toBeVisible();
  const crossedReads: string[] = [];
  const release = await holdReads(page, second.project.id, () => true);
  page.on("response", (response) => {
    const url = new URL(response.url());
    if (url.pathname.includes(second.company.id) && url.search.includes(first.project.id)) crossedReads.push(url.href);
  });
  try {
    // Without a reload, so that the first company's reads are still in the page's memory.
    await page.evaluate((route) => { history.pushState(null, "", route); dispatchEvent(new PopStateEvent("popstate")); }, second.route);
    await expect(page).toHaveURL(new RegExp(`/${second.company.issuePrefix}/projects/`));
    await expect(page.locator("[data-issue-row-id]")).toHaveCount(0);
  } finally { release(); }
  await expect(taskRow(page, "Second Task 001")).toBeVisible();
  await expect(page.getByText("Task 001", { exact: true })).toHaveCount(0);
  expect(crossedReads).toEqual([]);
});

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


    // The first paint can use the default style until the settings request
    // completes. Open controls in the style under test, not its predecessor.
    async function openProject(page: Page, route: string, live = false) {
      const styleReady = page.waitForResponse((response) => new URL(response.url()).pathname === settings)
        .then((response) => response.json());
      const subscribed = live
        ? page.waitForEvent("websocket", (ws) => new URL(ws.url()).pathname.endsWith("/events/ws"))
          .then((ws) => ws.waitForEvent("framereceived"))
        : undefined;
      await page.goto(route);
      expect((await styleReady).enableStreamlinedUi).toBe(enableStreamlinedUi);
      await subscribed;
      await nextPaint(page);
    }

    test("Kicked off by shows the person represented by the creating agent", async ({ page, request }) => {
      const { company, project, route } = await createProject(request);
      const agent = await createAgent(request, company.id);
      const sql = testDatabase();
      try {
        await sql`update issues set created_by_user_id = null, created_by_agent_id = ${agent.id},
          responsible_user_id = 'local-board' where project_id = ${project.id} and title = 'Task 001'`;
      } finally { await sql.end(); }
      await openProject(page, route);
      const row = taskRow(page, "Task 001");
      await expect(row).toBeVisible();
      await showColumn(page, "Kicked off by");
      await expect(row).toContainText("Local user");
      await expect(row).not.toContainText(agent.name);
    });

    test("the default list counts a live child beyond the newest page", async ({ page, request }) => {
      const { company, project, route } = await createProject(request);
      const agent = await createAgent(request, company.id);
      const sql = testDatabase();
      try {
        const [child] = await sql`update issues set assignee_agent_id = ${agent.id},
          parent_id = (select id from issues where project_id = ${project.id} and title = 'Task 001')
          where project_id = ${project.id} and title = 'Task 150' returning id`;
        await sql`insert into heartbeat_runs ${sql({
          id: randomUUID(), company_id: company.id, agent_id: agent.id, issue_id: child.id,
          scope_kind: "issue", status: "running", started_at: new Date(), context_snapshot: sql.json({ issueId: child.id }),
        })}`;
      } finally { await sql.end(); }
      await openProject(page, route);
      await expect(taskRow(page, "Task 001")).toContainText("1 live below");
    });

    test("Parent task identifies a later parent before and during a search", async ({ page, request }) => {
      const { route, identifier } = await withOldParent(request);
      await openProject(page, route);
      // The legacy whole list renders just 100 rows. Unnest to see the child
      // without scrolling to (and potentially fetching) the parent's page.
      if (!enableStreamlinedUi) await page.getByTitle("Disable parent-child nesting").click();
      const child = taskRow(page, "Needle child");
      await expect(child).toBeVisible();
      await showColumn(page, "Parent task");
      await expect.soft(child).toContainText(identifier);
      await page.getByLabel("Search tasks", { exact: true }).fill("Needle");
      await expect(page.locator("[data-issue-row-id]")).toHaveCount(1);
      await expect(child).toContainText(identifier);
    });

    test("the Parent group and its new sub-task dialog keep the parent during search", async ({ page, request }) => {
      const { route, identifier } = await withOldParent(request);
      await openProject(page, route);
      await expect(taskRow(page, "Task 000")).toBeVisible();
      await page.getByTitle("Group", { exact: true }).click();
      await page.getByRole("button", { name: "Parent Task", exact: true }).click();
      await page.keyboard.press("Escape");
      const label = `${identifier}: Task 150`;
      await expect(page.getByText(label, { exact: true })).toBeVisible();
      await page.getByLabel("Search tasks", { exact: true }).fill("Needle");
      await expect(page.locator("[data-issue-row-id]")).toHaveCount(1);
      await expect(page.getByText(label, { exact: true })).toBeVisible();
      await page.getByRole("button", { name: `New task in ${label}`, exact: true }).click();
      const dialog = page.getByRole("dialog").filter({ hasText: "Sub-task of" });
      await expect(dialog).toContainText(identifier);
      await expect(dialog).toContainText("Task 150");
    });

    test("Tags includes a key=value pair", async ({ page, request }) => {
      const { project, route } = await createProject(request);
      const sql = testDatabase();
      try {
        await sql`update issues set kv_labels = ${sql.json({ area: "ui" })}
          where project_id = ${project.id} and title = 'Task 001'`;
      } finally { await sql.end(); }
      await openProject(page, route);
      const row = taskRow(page, "Task 001");
      await expect(row).toBeVisible();
      await showColumn(page, "Tags");
      await expect(row).toContainText(/area\s*=\s*ui/);
    });

    test("Workspaces appears for a link beyond the first page and opens with the linked task", async ({ page, request }) => {
      const { company, project, route } = await createProject(request);
      const wasEnabled = (await json(await request.get(settings))).enableIsolatedWorkspaces;
      await json(await request.patch(settings, { data: { enableIsolatedWorkspaces: true } }));
      try {
        const sql = testDatabase();
        try {
          // Neither workspace surfaces on its own. Only the last task links the second one.
          const older = randomUUID(), newer = randomUUID();
          await sql`insert into project_workspaces (id, company_id, project_id, name, created_at)
            values (${older}, ${company.id}, ${project.id}, 'First workspace', now() - interval '1 day'),
                   (${newer}, ${company.id}, ${project.id}, 'Linked workspace', now())`;
          await sql`update issues set project_workspace_id = ${newer} where project_id = ${project.id} and title = ${OLDEST}`;
        } finally { await sql.end(); }
        await openProject(page, route);
        await expect(taskRow(page, "Task 001")).toBeVisible();
        await page.getByText("Workspaces", { exact: true }).click();
        await expect(page.getByText("Linked workspace", { exact: true })).toBeVisible();
        await expect(page.getByRole("link", { name: `${company.issuePrefix}-1`, exact: true })).toBeVisible();
      } finally {
        await json(await request.patch(settings, { data: { enableIsolatedWorkspaces: wasEnabled } }));
      }
    });

    test("a request for more rows during a live refresh survives that refresh", async ({ page, request }) => {
      const { project, route } = await createProject(request);
      await openProject(page, route, true);
      const rows = page.locator("[data-issue-row-id]");
      await expect(taskRow(page, "Task 001")).toBeVisible();
      const previousCount = await rows.count();
      const newestId = await taskRow(page, "Task 000").getAttribute("data-issue-row-id");
      // The unpaged list refreshes by ID. Once paged, hold the newest-first
      // request specifically, not the independent background read.
      const first: ReadFilter = (params) => !params.has("afterId") && !Number(params.get("offset"))
        && (!params.has("view") || params.get("sortField") === "updated");
      const release = await holdReads(page, project.id, first);
      try {
        const refresh = page.waitForRequest((r) => isListRead(project.id, first)(new URL(r.url())));
        // Edit the first task in place: changing the order can reset the rendered row limit.
        await json(await request.patch(`/api/issues/${newestId}`, { data: { title: "Edited at the top" } }));
        await refresh;
        await rows.last().scrollIntoViewIfNeeded();
        await nextPaint(page);
      } finally { release(); }
      await expect(taskRow(page, "Edited at the top")).toBeAttached();
      await expect.poll(() => rows.count(), { timeout: 30_000 }).toBeGreaterThan(previousCount);
    });

    test("a search in the list finds an older task before the background read finishes", async ({ page, request }) => {
      const { project, route } = await createProject(request);
      const release = await holdReads(page, project.id, (params) => params.get("sortField") === "id" && params.has("view"));
      try {
        await openProject(page, route);
        await expect(taskRow(page, "Task 001")).toBeVisible();
        const search = page.getByLabel("Search tasks", { exact: true });
        await search.fill("Aardvark");
        await expect(taskRow(page, OLDEST)).toBeVisible();
        await search.fill("");
        await expect(taskRow(page, "Task 001")).toBeVisible();
      } finally { release(); }
    });

    test("a saved board below the column limit waits for every task and never reads its columns one by one", async ({ page, request }) => {
      const { project, route } = await createProject(request);
      const sql = testDatabase();
      try {
        await sql`update issues set status = 'in_review' where project_id = ${project.id} and title = ${OLDEST}`;
      } finally { await sql.end(); }
      const columnReads: string[] = [];
      page.on("request", (read) => {
        const url = new URL(read.url());
        if (isListRead(project.id, (params) => params.has("displayStatus"))(url)) columnReads.push(url.search);
      });
      await openProject(page, route);
      await expect(taskRow(page, "Task 001")).toBeVisible();
      await page.getByRole("button", { name: "Board view" }).click();
      const newest = page.getByText("Task 001", { exact: true });
      const oldest = page.getByText(OLDEST, { exact: true });
      await expect(oldest).toBeVisible();
      await expect(newest).toBeVisible();

      const isWholeRead = (params: URLSearchParams) => params.get("sortField") === "id";
      const release = await holdReads(page, project.id, isWholeRead);
      try {
        const held = page.waitForRequest((read) => isListRead(project.id, isWholeRead)(new URL(read.url())));
        await page.reload();
        // This read starts once the first page is in.
        await held;
        await expect(page.getByRole("button", { name: "Board view" })).toBeVisible();
        await nextPaint(page);
        // A board of the first page alone would show wrong columns, so it shows none yet.
        await expect(newest).toHaveCount(0);
      } finally { release(); }
      await expect(oldest).toBeVisible();
      await expect(newest).toBeVisible();
      expect(columnReads).toEqual([]);
    });

    test("a large project's board counts every task while its columns load, opened from the list and saved", async ({ page, request }) => {
      const { project, route } = await createProject(request, { taskCount: 620 });
      const everyTask = page.getByText(/^Showing \d+ of 620$/);
      const onePage = page.getByText(/^Showing \d+ of 100$/);
      const isColumnRead = (params: URLSearchParams) => params.has("displayStatus");
      const release = await holdReads(page, project.id, isColumnRead);
      try {
        await openProject(page, route);
        await expect(taskRow(page, "Task 001")).toBeVisible();
        for (const open of [
          () => page.getByRole("button", { name: "Board view" }).click(),
          () => page.reload(),
        ]) {
          const held = page.waitForRequest((read) => isListRead(project.id, isColumnRead)(new URL(read.url())));
          await open();
          await held;
          await expect(everyTask).toBeVisible();
          await expect(onePage).toHaveCount(0);
        }
      } finally { release(); }
      // Then each column shows its first 200.
      await expect(page.getByText(/^Showing \d+ of 200$/)).toBeVisible();
    });

    for (const [size, taskCount] of [["one page", 60], ["more than one page", TASK_COUNT]] as const) {
      test(`the board finds a word that is only in a description, in a project of ${size}`, async ({ page, request }) => {
        const { project, route } = await createProject(request);
        const sql = testDatabase();
        try {
          await sql`delete from issues where project_id = ${project.id} and issue_number <= ${TASK_COUNT - taskCount}`;
          await sql`update issues set description = 'Ask the zookeeper first' where project_id = ${project.id} and title = 'Task 050'`;
        } finally { await sql.end(); }
        const columnReads: string[] = [];
        page.on("request", (read) => {
          const url = new URL(read.url());
          if (isListRead(project.id, (params) => params.has("displayStatus"))(url)) columnReads.push(url.search);
        });
        await openProject(page, route);
        await expect(taskRow(page, "Task 001")).toBeVisible();
        await page.getByRole("button", { name: "Board view" }).click();
        const newest = page.getByText("Task 001", { exact: true });
        const match = page.getByText("Task 050", { exact: true });
        await expect(newest).toBeVisible();

        const search = page.getByLabel("Search tasks", { exact: true });
        await search.fill("zookeeper");
        await expect(newest).toHaveCount(0);
        await expect(match).toBeVisible();
        await search.fill("Task 001");
        await expect(newest).toBeVisible();
        await expect(match).toHaveCount(0);
        await search.fill("");
        await expect(newest).toBeVisible();
        expect(columnReads).toEqual([]);
      });
    }

    test("a board whose full read fails shows one Retry and no columns, and recovers", async ({ page, request }) => {
      const { project, route } = await createProject(request);
      await openProject(page, route);
      await expect(taskRow(page, "Task 001")).toBeVisible();
      await page.getByRole("button", { name: "Board view" }).click();
      const newest = page.getByText("Task 001", { exact: true });
      await expect(newest).toBeVisible();
      let fail = true;
      await page.route(isListRead(project.id, (params) => params.get("sortField") === "id"),
        (read) => fail ? read.abort("connectionreset") : read.continue());
      await page.reload();
      const retry = page.getByRole("button", { name: "Retry loading tasks" });
      await expect(retry).toHaveCount(1, { timeout: 60_000 });
      await expect(newest).toHaveCount(0);
      fail = false;
      await retry.click();
      await expect(newest).toBeVisible();
      await expect(retry).toHaveCount(0);
    });

    if (enableStreamlinedUi) {
      test("a board search whose read of the descriptions fails keeps title matches and offers Retry", async ({ page, request }) => {
        const { project, route } = await createProject(request);
        const sql = testDatabase();
        try {
          await sql`update issues set description = 'Ask about Task 002' where project_id = ${project.id} and title = 'Task 050'`;
        } finally { await sql.end(); }
        let fail = true;
        await openProject(page, route);
        await expect(taskRow(page, "Task 001")).toBeVisible();
        await page.getByRole("button", { name: "Board view" }).click();
        await expect(page.getByText("Task 001", { exact: true })).toBeVisible();
        await page.route(isListRead(project.id, (params) => params.get("sortField") === "id" && params.get("view") === "compact"),
          (read) => fail ? read.abort("connectionreset") : read.continue());
        await page.getByLabel("Search tasks", { exact: true }).fill("Task 002");
        await expect(page.getByText("Task 001", { exact: true })).toHaveCount(0);
        await expect(page.getByText("Task 002", { exact: true })).toBeVisible();
        const retry = page.getByRole("button", { name: "Retry loading tasks" });
        await expect(page.getByText("Loading more tasks…")).toBeVisible();
        // The app tries again by itself first.
        await expect(retry).toBeVisible({ timeout: 60_000 });
        await expect(page.getByText("Task 050", { exact: true })).toHaveCount(0);
        fail = false;
        await retry.click();
        await expect(page.getByText("Task 050", { exact: true })).toBeVisible();
      });
    }

    test("on a phone, retry restores a missing parent without replacing the search results", async ({ page, request }) => {
      await page.setViewportSize({ width: 390, height: 844 });
      const { route, project, identifier, parentId } = await withOldParent(request);
      const wholeRead = isListRead(project.id, (params) => params.get("sortField") === "id");
      await page.route(wholeRead, (read) => read.abort("connectionreset"));
      await openProject(page, route);
      const child = taskRow(page, "Needle child");
      await expect(child).toBeVisible();
      await page.getByLabel("Search tasks", { exact: true }).fill("Needle");
      await expect(page.locator("[data-issue-row-id]")).toHaveCount(1);
      await page.getByTitle("Group", { exact: true }).click();
      await page.getByRole("button", { name: "Parent Task", exact: true }).click();
      await page.keyboard.press("Escape");
      const group = page.locator(`[data-issues-group-key="${parentId}"]`);
      const retry = page.getByRole("button", { name: "Retry task details" });
      await expect(retry).toBeVisible({ timeout: 60_000 });
      await expect(child).toBeVisible();
      await expect(group).toBeVisible();
      await expect(group).not.toContainText(parentId.slice(0, 8));
      await page.unroute(wholeRead);
      await retry.click();
      await expect(group).toContainText(`${identifier}: Task 150`);
      await expect(retry).toHaveCount(0);
      await expect(page.locator("[data-issue-row-id]")).toHaveCount(1);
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
      const releaseWholeRead = await holdReads(page, project.id, (params) => params.get("sortField") === "id");
      await openProject(page, route);
      await expect(rows).toHaveCount(100);
      const newestFirst = await rowIds(page);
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
      await openProject(page, route, true);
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
      await openProject(page, route);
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
      await openProject(page, route, true);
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
