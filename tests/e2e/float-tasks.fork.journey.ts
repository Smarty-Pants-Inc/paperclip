import type { Locator, Page, TestInfo } from "@playwright/test";
import { openProject } from "./float.ways";
import { expect, test, type Float, type Person } from "./float.shared";

// Tasks and the window for a new task in the Float look: what a person sees and does there, on a computer and on a
// phone, and what is still there after a reload. Everything a journey starts from is made through the product's routes.
// A company has agents, or the app would send its people to make one. No agent ever wakes (no heartbeat), so nothing here
// runs a model.

type Task = {
  id: string; identifier: string; title: string; status: string; workMode: string;
  projectId: string | null; assigneeAgentId: string | null; parentId: string | null;
};
type Named = { id: string; name: string };

const SLOW = 45_000;

const isPhone = (testInfo: TestInfo) => testInfo.project.name === "phone";
const list = (page: Page) => page.getByRole("main").getByRole("region", { name: "Tasks" });
const rows = (page: Page) => list(page).getByRole("link");
const row = (page: Page, title: string) => rows(page).filter({ hasText: title });
const view = (page: Page, name: "Mine" | "Active" | "Done" | "All") =>
  page.getByRole("group", { name: "Show", exact: true }).getByRole("button", { name, exact: true });
const search = (page: Page) => page.getByRole("textbox", { name: "Search tasks" });
const address = (page: Page) => new URL(page.url()).searchParams.get("view");
const picture = (page: Page, testInfo: TestInfo, name: string) => page.screenshot({ path: testInfo.outputPath(`${name}.png`) });

const window_ = (page: Page) => page.getByRole("dialog");
const writing = (page: Page) => window_(page).locator('[contenteditable="true"]');
const start = (page: Page) => window_(page).getByRole("button", { name: "Start", exact: true });
const more = (page: Page) => page.getByRole("button", { name: "More for Tasks" });
const newTask = (page: Page) => page.getByRole("main").getByRole("button", { name: "New task", exact: true });

/** The Tasks page, reached the way people reach it: from where the app opens, by the link in its navigation. */
async function openTasks(person: Person, showing: "Mine" | "Active" | "Done" | "All" = "Active") {
  const page = await person.open("/dashboard");
  await page.getByRole("link", { name: "Tasks", exact: true }).filter({ visible: true }).first().click({ timeout: SLOW });
  await expect(list(page).getByRole("heading", { name: "Tasks", level: 1 })).toBeVisible({ timeout: SLOW });
  if (showing !== "Active") await view(page, showing).click();
  await expect(view(page, showing)).toHaveAttribute("aria-pressed", "true");
  return page;
}

const agent = (float: Float, name: string, role: string) => float.owner.ok<Named>("POST", `/api/companies/${float.company.id}/agents`, {
  name, role, adapterType: "process", adapterConfig: { command: "true" },
  runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
});
/**
 * The company's agents as they usually are: the owner's own, which is the first one made and which only its owner may
 * give work to, and Dana, who takes work from everybody.
 */
async function team(float: Float) {
  await agent(float, "Olivia", "general");
  return agent(float, "Dana", "ceo");
}
const project = (float: Float, name: string) => float.owner.ok<Named>("POST", `/api/companies/${float.company.id}/projects`, { name });
const task = (person: Person, float: Float, title: string, more: Record<string, unknown> = {}) =>
  person.ok<Task>("POST", `/api/companies/${float.company.id}/issues`, { title, status: "todo", allowDuplicate: true, ...more });
const found = async (float: Float, title: string) =>
  (await float.owner.ok<Task[]>("GET", `/api/companies/${float.company.id}/issues?q=${encodeURIComponent(title)}`))
    .filter((item) => item.title === title);
/** The one task with this title, as the server has it. */
async function saved(float: Float, title: string): Promise<Task> {
  await expect.poll(async () => (await found(float, title)).length, { timeout: SLOW }).toBe(1);
  const [item] = await found(float, title);
  return float.owner.ok<Task>("GET", `/api/issues/${item!.id}`);
}

test("Tasks: Mine, Active, Done and All, and a row opens its task", async ({ float }, testInfo) => {
  await team(float);
  const { owner, member } = float;
  const shop = await project(float, "Shop");
  await task(owner, float, "Count the returns", { projectId: shop.id });
  await task(owner, float, "Order new labels", { assigneeUserId: member.id });
  await task(owner, float, "Close last month", { status: "done" });
  await task(owner, float, "Ideas for spring", { status: "backlog" });

  const page = await openTasks(member);
  await expect(row(page, "Count the returns")).toContainText("Shop", { timeout: SLOW });
  await expect(row(page, "Order new labels")).toBeVisible();
  await expect(row(page, "Close last month")).toHaveCount(0);
  await expect(row(page, "Ideas for spring")).toHaveCount(0);
  await picture(page, testInfo, "active");

  await view(page, "Mine").click();
  await expect(row(page, "Order new labels")).toBeVisible({ timeout: SLOW });
  await expect(rows(page)).toHaveCount(1);
  await picture(page, testInfo, "mine");
  await view(page, "Done").click();
  await expect(row(page, "Close last month")).toBeVisible({ timeout: SLOW });
  await expect(rows(page)).toHaveCount(1);
  await view(page, "All").click();
  await expect(rows(page)).toHaveCount(4, { timeout: SLOW });

  // The view a person had last is there after a reload, and when they come back by the link.
  await page.reload();
  await expect(view(page, "All")).toHaveAttribute("aria-pressed", "true", { timeout: SLOW });
  await expect(rows(page)).toHaveCount(4, { timeout: SLOW });

  await row(page, "Count the returns").click();
  await expect(page).toHaveURL(/\/issues\/[A-Z]+-\d+/, { timeout: SLOW });
  await expect(page.getByRole("main").getByText("Count the returns").filter({ visible: true }).first()).toBeVisible({ timeout: SLOW });
});

test("Tasks: search and the filter narrow the list, and both can be taken back", async ({ float }, testInfo) => {
  await team(float);
  const shop = await project(float, "Shop");
  const site = await project(float, "Website");
  await task(float.owner, float, "Prices in pounds", { projectId: shop.id });
  await task(float.owner, float, "New home page", { projectId: site.id });
  const form = await task(float.owner, float, "Contact form", { projectId: site.id });

  const page = await openTasks(float.member);
  await expect(rows(page)).toHaveCount(3, { timeout: SLOW });
  // A task's number is not in the list, as drawn, and a search for it still finds the task.
  await expect(list(page).getByText(form.identifier)).toHaveCount(0);
  await search(page).fill(form.identifier);
  await expect(rows(page)).toHaveCount(1, { timeout: SLOW });
  await expect(row(page, "Contact form")).toBeVisible();
  await search(page).fill("pounds");
  await expect(rows(page)).toHaveCount(1, { timeout: SLOW });
  await page.reload();
  await expect(search(page)).toHaveValue("pounds", { timeout: SLOW });
  await search(page).press("Escape");
  await expect(search(page)).toHaveValue("");

  await view(page, "Active").click();
  await expect(rows(page)).toHaveCount(3, { timeout: SLOW });
  const filter = page.getByRole("main").getByRole("button", { name: /^Filter/ });
  await filter.click();
  await page.getByRole("dialog").getByText("Website", { exact: true }).click();
  await page.keyboard.press("Escape");
  await expect(rows(page)).toHaveCount(2, { timeout: SLOW });
  await expect(filter).toHaveAccessibleName("Filter, 1 active");
  await picture(page, testInfo, "filtered");

  await search(page).fill("nothing like this");
  await expect(list(page).getByRole("heading", { name: "No tasks match" })).toBeVisible({ timeout: SLOW });
  await picture(page, testInfo, "no-match");
  await list(page).getByRole("button", { name: "Clear search and filters" }).click();
  await expect(rows(page)).toHaveCount(3, { timeout: SLOW });
  await expect(search(page)).toHaveValue("");
  await expect(filter).toHaveAccessibleName("Filter");
});

test("Tasks: a company with no tasks says so in each view", async ({ float }, testInfo) => {
  await team(float);
  const page = await openTasks(float.reader);
  for (const name of ["Active", "Mine", "Done", "All"] as const) {
    await view(page, name).click();
    await expect(list(page).getByRole("heading", { name: "Nothing here" })).toBeVisible({ timeout: SLOW });
    await expect(rows(page)).toHaveCount(0);
  }
  await picture(page, testInfo, "empty");
});

test("Tasks: an address of a view that left the page opens the nearest of the four", async ({ float }) => {
  await team(float);
  await task(float.owner, float, "Keep the old links");
  const page = await openTasks(float.member);
  const nearest: [string, string][] = [
    ["/issues?view=unread", "mine"], ["/issues?view=recent", "mine"], ["/issues?view=needs_attention", "mine"],
    ["/issues?view=inbox", "mine"], ["/issues?view=blocked", "active"], ["/issues?view=backlog", "all"],
    ["/issues?view=everything", "all"], ["/issues?view=archived", "all"], ["/issues/done", "done"],
    ["/issues/all", "all"], ["/inbox/unread", "mine"], ["/issues?status=done", "all"],
  ];
  for (const [from, to] of nearest) {
    await page.goto(float.url(from));
    await expect.poll(() => address(page), { message: from, timeout: SLOW }).toBe(to);
    await expect(list(page).getByRole("heading", { name: "Tasks", level: 1 })).toBeVisible({ timeout: SLOW });
  }
});

test("Tasks: more tasks than one screen draws can all be reached", async ({ float }) => {
  await team(float);
  const count = 205;
  for (let number = 1; number <= count; number += 1) {
    await task(float.owner, float, `Stock item ${String(number).padStart(3, "0")}`);
  }
  const page = await openTasks(float.member, "All");
  await expect(rows(page).first()).toBeVisible({ timeout: SLOW });
  // Coming near the end draws the next rows, and then asks the server for the next page.
  await expect.poll(async () => {
    await rows(page).last().scrollIntoViewIfNeeded();
    return rows(page).count();
  }, { timeout: 90_000 }).toBe(count);
  await expect(row(page, "Stock item 001")).toHaveCount(1);
});

test("Tasks: a person archives a task from Mine and brings it back", async ({ float }, testInfo) => {
  await team(float);
  const { member } = float;
  await task(member, float, "Water the plants", { assigneeUserId: member.id });
  await task(member, float, "Return the keys");

  const page = await openTasks(member, "Mine");
  await expect(rows(page)).toHaveCount(2, { timeout: SLOW });
  if (isPhone(testInfo)) {
    // A finger swipes the row to the left.
    const box = (await row(page, "Water the plants").boundingBox())!;
    const finger = await page.context().newCDPSession(page);
    const y = box.y + box.height / 2;
    const x = box.x + box.width - 20;
    await finger.send("Input.dispatchTouchEvent", { type: "touchStart", touchPoints: [{ x, y }] });
    for (let step = 1; step <= 12; step += 1) {
      await finger.send("Input.dispatchTouchEvent", { type: "touchMove", touchPoints: [{ x: x - step * 24, y }] });
    }
    await finger.send("Input.dispatchTouchEvent", { type: "touchEnd", touchPoints: [] });
  } else {
    await row(page, "Water the plants").hover();
    await list(page).locator(".ft-item", { hasText: "Water the plants" }).getByRole("button", { name: "Archive" }).click();
  }
  await expect(rows(page)).toHaveCount(1, { timeout: SLOW });
  await page.reload();
  await expect(row(page, "Return the keys")).toBeVisible({ timeout: SLOW });
  await expect(row(page, "Water the plants")).toHaveCount(0);

  // It stays in All, where the way back is.
  await view(page, "All").click();
  await expect(row(page, "Water the plants")).toBeVisible({ timeout: SLOW });
  if (!isPhone(testInfo)) await row(page, "Water the plants").hover();
  await picture(page, testInfo, "archived-in-all");
  const arrows = await list(page).locator(".fl-chev").evaluateAll((found) => found.map((item) => Math.round(item.getBoundingClientRect().x)));
  expect(new Set(arrows).size).toBe(1);
  // The way back covers nothing of its row.
  const line = list(page).locator(".ft-item", { hasText: "Water the plants" });
  if (isPhone(testInfo)) {
    const back = (await line.getByRole("button", { name: "Unarchive" }).boundingBox())!;
    const link = (await line.getByRole("link").boundingBox())!;
    expect(back.x).toBeGreaterThanOrEqual(Math.floor(link.x + link.width));
  }
  await list(page).locator(".ft-item", { hasText: "Water the plants" }).getByRole("button", { name: "Unarchive" }).click();
  await expect(list(page).getByRole("button", { name: "Unarchive" })).toHaveCount(0, { timeout: SLOW });
  await view(page, "Mine").click();
  await expect(rows(page)).toHaveCount(2, { timeout: SLOW });
});

test("Tasks: the board moves a task by dragging, and a reader's drag changes nothing", async ({ float }, testInfo) => {
  await team(float);
  const moved = await task(float.owner, float, "Paint the door", { status: "backlog" });
  await task(float.owner, float, "Buy the paint");
  const page = await openTasks(float.member, "All");
  await expect(rows(page)).toHaveCount(2, { timeout: SLOW });
  const layout = page.getByRole("group", { name: "Show as" });
  if (isPhone(testInfo)) {
    // A phone's head stays as drawn: list and board are chosen in the page's menu.
    await expect(layout).toHaveCount(0);
    await more(page).click();
    await expect(page.getByRole("menuitemcheckbox", { name: "List" })).toHaveAttribute("aria-checked", "true");
    await page.getByRole("menuitemcheckbox", { name: "Board" }).click();
    const board = page.getByRole("region", { name: "Task board columns" });
    await expect(board.getByText("Paint the door")).toBeVisible({ timeout: SLOW });
    await picture(page, testInfo, "board");
    await page.reload();
    await expect(board).toBeVisible({ timeout: SLOW });
    await more(page).click();
    await page.getByRole("menuitemcheckbox", { name: "List" }).click();
    await expect(board).toHaveCount(0);
    await expect(rows(page)).toHaveCount(2);
    return;
  }
  // A computer chooses beside the search, and has no menu outside Mine.
  await expect(more(page)).toHaveCount(0);
  const drag = async (on: Page, title: string, onto: string) => {
    const from = (await row(on, title).boundingBox())!;
    const to = (await row(on, onto).boundingBox())!;
    await on.mouse.move(from.x + 40, from.y + 20);
    await on.mouse.down();
    await on.mouse.move(to.x + 40, to.y + 30, { steps: 15 });
    await on.mouse.up();
  };
  const status = async () => (await float.owner.ok<Task>("GET", `/api/issues/${moved.id}`)).status;
  await layout.getByRole("button", { name: "Board", exact: true }).click();
  await expect(page.getByRole("region", { name: "Task board columns" })).toBeVisible({ timeout: SLOW });
  await picture(page, testInfo, "board");
  await drag(page, "Paint the door", "Buy the paint");
  await expect.poll(status, { timeout: SLOW }).toBe("todo");
  await page.reload();
  await expect(layout.getByRole("button", { name: "Board", exact: true })).toHaveAttribute("aria-pressed", "true", { timeout: SLOW });
  await expect(row(page, "Paint the door")).toBeVisible({ timeout: SLOW });

  // The reader sees the same board. The server refuses the move, and the page says so.
  await task(float.owner, float, "Sweep the yard", { status: "backlog" });
  const readers = await openTasks(float.reader, "All");
  await readers.getByRole("group", { name: "Show as" }).getByRole("button", { name: "Board", exact: true }).click();
  await expect(row(readers, "Sweep the yard")).toBeVisible({ timeout: SLOW });
  const refused = readers.waitForResponse((response) => response.request().method() === "PATCH" && response.url().includes("/api/issues/"));
  await drag(readers, "Sweep the yard", "Buy the paint");
  expect((await refused).status()).toBe(403);
  await expect(list(readers).getByRole("alert")).toBeVisible({ timeout: SLOW });
  await picture(readers, testInfo, "board-refused");
  await list(readers).getByRole("alert").getByRole("button", { name: "Retry" }).click();
  await expect(row(readers, "Sweep the yard")).toBeVisible({ timeout: SLOW });
  expect((await found(float, "Sweep the yard"))[0]!.status).toBe("backlog");
  expect(await float.reader.status("PATCH", `/api/issues/${moved.id}`, { status: "done" })).toBe(403);
});

test("New task: asks first for what should get done, keeps a draft and saves", async ({ float }, testInfo) => {
  const lead = await team(float);
  const page = await openTasks(float.member);
  await newTask(page).click();
  await expect(writing(page)).toBeVisible({ timeout: SLOW });
  await expect(window_(page).getByText("What should get done?")).toBeVisible();
  await expect(window_(page).getByText("For Dana", { exact: true })).toBeVisible({ timeout: SLOW });
  await expect(start(page)).toBeDisabled();
  // The other fields wait behind "More options".
  await expect(window_(page).getByTestId("task-chat-composer-actions")).toBeHidden();
  // One button sends: Start, at the top.
  await expect(window_(page).getByTestId("task-chat-composer-send")).toBeHidden();
  await picture(page, testInfo, "asks-first");

  await writing(page).click();
  await page.keyboard.type("Order the Easter boxes");
  await window_(page).getByRole("button", { name: "Cancel", exact: true }).click();
  await expect(window_(page)).toBeHidden();
  await page.reload();
  await newTask(page).click({ timeout: SLOW });
  await expect(writing(page)).toContainText("Order the Easter boxes", { timeout: SLOW });
  await start(page).click();
  await expect(window_(page)).toBeHidden({ timeout: SLOW });
  await expect(row(page, "Order the Easter boxes")).toBeVisible({ timeout: SLOW });

  expect((await saved(float, "Order the Easter boxes")).assigneeAgentId).toBe(lead.id);
  await page.reload();
  await expect(row(page, "Order the Easter boxes")).toBeVisible({ timeout: SLOW });
  await newTask(page).click();
  await expect(writing(page)).toHaveText("", { timeout: SLOW });
});

test("New task: More options sets the project, the agent, Plan mode and a file", async ({ float }, testInfo) => {
  await team(float);
  const helper = await agent(float, "Sam", "engineer");
  const site = await project(float, "Website");
  const page = await openTasks(float.member);
  await newTask(page).click();
  await writing(page).click({ timeout: SLOW });
  await page.keyboard.type("Plan the spring window");
  await window_(page).getByRole("button", { name: "More options" }).click();
  // Still one button sends, also with every field in sight.
  await expect(window_(page).getByTestId("task-chat-composer-actions")).toBeVisible();
  await expect(window_(page).getByTestId("task-chat-composer-send")).toBeHidden();

  await window_(page).getByTestId("task-chat-composer-context").getByRole("button").first().click();
  await page.getByText("Website", { exact: true }).last().click();
  await window_(page).getByTestId("task-chat-composer-selection").getByRole("button").first().click();
  await page.getByText("Sam", { exact: true }).last().click();
  await window_(page).getByRole("button", { name: "Add to composer" }).click();
  const chooser = page.waitForEvent("filechooser");
  await page.getByText("Files and images", { exact: true }).click();
  await (await chooser).setFiles({ name: "brief.txt", mimeType: "text/plain", buffer: Buffer.from("Three windows, one theme.") });
  await window_(page).getByRole("button", { name: "Add to composer" }).click();
  await page.getByText("Plan mode", { exact: true }).last().click();
  await expect(window_(page).getByText("brief.txt").first()).toBeVisible();
  await picture(page, testInfo, "more-options");
  await start(page).click();
  await expect(window_(page)).toBeHidden({ timeout: SLOW });

  const made = await saved(float, "Plan the spring window");
  expect(made).toMatchObject({ projectId: site.id, assigneeAgentId: helper.id, workMode: "planning" });
  await expect.poll(async () => (await float.owner.ok<{ key: string }[]>("GET", `/api/issues/${made.id}/documents`)).map((item) => item.key),
    { timeout: SLOW }).toContain("brief");
  await page.reload();
  await expect(row(page, "Plan the spring window")).toContainText("Website", { timeout: SLOW });
});

test("New task: the same window from a project, from an agent and under a task", async ({ float }, testInfo) => {
  await team(float);
  const helper = await agent(float, "Sam", "engineer");
  const site = await project(float, "Website");
  const parent = await task(float.owner, float, "Open the second shop");
  const page = await float.member.open("/projects");

  const write = async (title: string) => {
    await writing(page).click({ timeout: SLOW });
    await page.keyboard.type(title);
    // A task that nobody is asked to do is created; one for an agent starts.
    await window_(page).getByRole("button", { name: /^(Start|Create)$/ }).click();
    await expect(window_(page)).toBeHidden({ timeout: SLOW });
  };

  await openProject(page, "Website");
  await page.getByRole("main").getByRole("button", { name: /new task/i }).first().click({ timeout: SLOW });
  await expect(window_(page).getByText(/In Website/)).toBeVisible({ timeout: SLOW });
  await picture(page, testInfo, "from-project");
  await write("Choose the shop photos");
  expect((await saved(float, "Choose the shop photos")).projectId).toBe(site.id);

  await page.goto(float.url("/agents/all"));
  await page.getByRole("main").getByText("Sam", { exact: true }).filter({ visible: true }).first().click({ timeout: SLOW });
  await page.getByRole("main").getByRole("button", { name: /new task|assign task/i }).first().click({ timeout: SLOW });
  await expect(window_(page).getByText(/For Sam/)).toBeVisible({ timeout: SLOW });
  await picture(page, testInfo, "from-agent");
  await write("Fix the till");
  expect((await saved(float, "Fix the till")).assigneeAgentId).toBe(helper.id);

  await page.goto(float.url(`/issues/${parent.identifier}`));
  await page.getByRole("button", { name: "More task actions" }).filter({ visible: true }).first().click({ timeout: SLOW });
  await page.getByRole("button", { name: "Add subtask" }).filter({ visible: true }).click();
  await expect(window_(page).getByRole("heading", { name: "New sub-task" })).toBeVisible({ timeout: SLOW });
  await expect(window_(page).getByText("Sub-task of")).toBeVisible();
  await picture(page, testInfo, "sub-task");
  await write("Sign the lease");
  expect((await saved(float, "Sign the lease")).parentId).toBe(parent.id);
});

test("New task: a reader's task is refused and nothing is made", async ({ float }, testInfo) => {
  await team(float);
  const page = await openTasks(float.reader);
  await newTask(page).click();
  await writing(page).click({ timeout: SLOW });
  await page.keyboard.type("Not mine to make");
  const refused = page.waitForResponse((response) => response.request().method() === "POST" && /\/api\/companies\/[^/]+\/issues$/.test(response.url()));
  await window_(page).getByRole("button", { name: /^(Start|Create)$/ }).click();
  expect((await refused).status()).toBe(403);
  // What was written is not lost: the window says why, with the text still in it.
  await expect(window_(page).getByRole("alert")).toBeVisible({ timeout: SLOW });
  await expect(writing(page)).toContainText("Not mine to make");
  await picture(page, testInfo, "refused");
  expect(await found(float, "Not mine to make")).toHaveLength(0);
  expect(await float.reader.status("POST", `/api/companies/${float.company.id}/issues`, { title: "Nor this" })).toBe(403);
});

const cancel = (page: Page) => window_(page).getByRole("button", { name: "Cancel", exact: true });
const filterButton = (page: Page) => page.getByRole("main").getByRole("button", { name: /^Filter/ });
const filters = (page: Page) => page.getByRole("dialog", { name: "Filters" });

test("Tasks: a row says who has it, its project and what is unread, under the count of what is in progress", async ({ float }, testInfo) => {
  await team(float);
  const { owner, member } = float;
  const shop = await project(float, "Shop");
  const read = await task(member, float, "Count the returns", { projectId: shop.id });
  await owner.ok("POST", `/api/issues/${read.id}/comments`, { body: "The list is at the till." });
  await task(owner, float, "Paint the door", { status: "in_progress", assigneeUserId: member.id });
  const page = await openTasks(member, "Mine");
  await expect(list(page).getByText("1 in progress", { exact: true })).toBeVisible({ timeout: SLOW });
  await expect(row(page, "Count the returns").getByRole("img", { name: "Unread" })).toBeVisible({ timeout: SLOW });
  await expect(row(page, "Paint the door").getByRole("img", { name: "Unread" })).toHaveCount(0);
  await expect(row(page, "Paint the door").getByTitle(member.name)).toBeVisible();
  await expect(row(page, "Count the returns")).toContainText("Shop");
  // The time of the last change stands in the row on a computer; a phone leaves it out, as drawn.
  await expect(row(page, "Paint the door").locator("time")).toBeVisible({ visible: !isPhone(testInfo) });
});

test("Tasks: the open filter keeps the page behind it still, and a button that clears leaves the keyboard in the search", async ({ float }) => {
  await team(float);
  await task(float.owner, float, "Count the returns");
  const page = await openTasks(float.member, "All");
  await expect(rows(page)).toHaveCount(1, { timeout: SLOW });
  const mine = (await view(page, "Mine").boundingBox())!;
  await filterButton(page).focus();
  await page.keyboard.press("Enter");
  await expect(filters(page).locator(":focus")).toHaveCount(1);
  // The filter starts to listen for presses beside it on a timer it sets as it opens. One of our own, set later,
  // rings after it.
  await page.evaluate(() => new Promise((rung) => setTimeout(rung, 0)));
  // A press beside the filter closes it and does nothing else.
  await page.mouse.click(mine.x + mine.width / 2, mine.y + mine.height / 2);
  await expect(filters(page)).toBeHidden();
  await expect(view(page, "All")).toHaveAttribute("aria-pressed", "true");
  expect(address(page)).toBe("all");
  await filterButton(page).focus();
  await page.keyboard.press("Enter");
  await page.keyboard.press("Escape");
  await expect(filterButton(page)).toBeFocused();

  await search(page).fill("nothing like this");
  await list(page).getByRole("button", { name: "Clear search and filters" }).focus();
  await page.keyboard.press("Enter");
  await expect(search(page)).toBeFocused();
  await expect(rows(page)).toHaveCount(1, { timeout: SLOW });
  await search(page).fill("count");
  await list(page).getByRole("button", { name: "Clear search", exact: true }).focus();
  await page.keyboard.press("Enter");
  await expect(search(page)).toHaveValue("");
  await expect(search(page)).toBeFocused();
});

test("New task: the keyboard goes into the window, round it and back to where it was", async ({ float }) => {
  await team(float);
  const parent = await task(float.owner, float, "Open the second shop");
  const page = await openTasks(float.member);
  const open = async () => {
    await newTask(page).focus();
    await page.keyboard.press("Enter");
    await expect(writing(page)).toBeFocused({ timeout: SLOW });
  };
  // The first opening, when the window's code has only just been asked for.
  await open();
  await page.keyboard.press("Escape");
  await expect(newTask(page)).toBeFocused();

  await open();
  const more = window_(page).getByRole("button", { name: "More options" });
  await page.keyboard.press("Tab");
  await expect(more).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(cancel(page)).toBeFocused();
  await page.keyboard.press("Shift+Tab");
  await page.keyboard.press("Enter");
  await expect(more).toHaveCount(0);
  await expect(writing(page)).toBeFocused();
  // In a list, Tab still indents.
  await page.keyboard.type("- one");
  await expect(writing(page).locator("li")).toHaveCount(1);
  await page.keyboard.press("Tab");
  await expect(writing(page)).toBeFocused();
  await cancel(page).focus();
  await page.keyboard.press("Enter");
  await expect(newTask(page)).toBeFocused();

  await open();
  await page.keyboard.press("ControlOrMeta+a");
  await page.keyboard.press("Backspace");
  await page.keyboard.type("Made with the keyboard");
  await start(page).focus();
  await page.keyboard.press("Enter");
  await expect(window_(page)).toBeHidden({ timeout: SLOW });
  await expect(newTask(page)).toBeFocused();

  // The key C from a row, and an entry of a menu.
  await row(page, "Open the second shop").focus();
  await page.keyboard.press("c");
  await expect(writing(page)).toBeFocused({ timeout: SLOW });
  await page.keyboard.press("Escape");
  await expect(row(page, "Open the second shop")).toBeFocused();
  await page.goto(float.url(`/issues/${parent.identifier}`));
  const actions = page.getByRole("button", { name: "More task actions" }).filter({ visible: true }).first();
  await actions.focus({ timeout: SLOW });
  await page.keyboard.press("Enter");
  await page.getByRole("button", { name: "Add subtask" }).filter({ visible: true }).focus();
  await page.keyboard.press("Enter");
  await expect(writing(page)).toBeFocused({ timeout: SLOW });
  await page.keyboard.press("Escape");
  await expect(actions).toBeFocused();
});

test("Tasks and New task take their cards' ink, and a long text stays inside the window", async ({ float }, testInfo) => {
  await team(float);
  await task(float.owner, float, "Count the returns");
  const page = await openTasks(float.member);
  await expect(rows(page)).toHaveCount(1, { timeout: SLOW });
  // A theme whose cards have an ink of their own.
  await page.addStyleTag({ content: "[data-ui-float] * { --card-foreground: rgb(200, 0, 0); }" });
  await expect(row(page, "Count the returns").locator("b")).toHaveCSS("color", "rgb(200, 0, 0)");
  await newTask(page).click();
  await writing(page).click({ timeout: SLOW });
  await page.keyboard.type("Order the Easter boxes");
  await expect(writing(page).getByText("Order the Easter boxes")).toHaveCSS("color", "rgb(200, 0, 0)");
  await window_(page).getByRole("button", { name: "More options" }).click();
  await expect(window_(page).getByTestId("task-chat-composer-selection").getByText("Dana")).toHaveCSS("color", "rgb(200, 0, 0)");
  await writing(page).click();
  await page.keyboard.press("End");

  const size = page.viewportSize()!;
  // As low as a small laptop's window at a large zoom.
  await page.setViewportSize({ width: size.width, height: 260 });
  for (let line = 1; line <= 24; line += 1) {
    await page.keyboard.press("Shift+Enter");
    await page.keyboard.type(`line ${line}`);
  }
  const box = (await window_(page).boundingBox())!;
  expect(box.y).toBeGreaterThanOrEqual(0);
  expect(box.y + box.height).toBeLessThanOrEqual(261);
  await expect(start(page)).toBeInViewport();
  await picture(page, testInfo, "long-text");

  if (isPhone(testInfo)) {
    // A phone's keyboard leaves only the upper part of the screen free. No test browser has one, so the page is told
    // what a phone would tell it.
    await page.setViewportSize(size);
    await page.evaluate(() => {
      Object.defineProperty(window.visualViewport, "height", { configurable: true, get: () => 500 });
      window.visualViewport!.dispatchEvent(new Event("resize"));
    });
    // The sheet from below stands on the keyboard, not under it and not at the top.
    await expect.poll(async () => {
      const above = (await window_(page).boundingBox())!;
      return Math.round(above.y + above.height);
    }).toBe(500);
    await picture(page, testInfo, "above-the-keyboard");
  }
});

test("Tasks and New task 320 px wide: every button is 44 px, nothing sticks out, lines grow with the letters", async ({ float }) => {
  await team(float);
  const long = "Quarterly reconciliation of the international wholesale distribution accounts";
  const books = await project(float, long);
  await task(float.owner, float, "Pneumonoultramicroscopicsilicovolcanoconiosisanddonaudampfschifffahrt", { projectId: books.id });
  const page = await openTasks(float.member, "All");
  await page.setViewportSize({ width: 320, height: 640 });
  await expect(rows(page)).toHaveCount(1, { timeout: SLOW });
  /** What can be pressed or typed in and is under 44 px, or reaches past the screen's side. */
  const tooSmall = (selector: string) => page.locator(selector).evaluate((scope) =>
    Array.from(scope.querySelectorAll<HTMLElement>("button, a[href], input, label"))
      .filter((item) => item.getClientRects().length > 0 && getComputedStyle(item).visibility !== "hidden")
      // A tick's box is 16 px; its whole line is what one presses.
      .filter((item) => item.getAttribute("role") !== "checkbox" && !(item.tagName === "LABEL" && !item.querySelector('[role="checkbox"]')))
      .map((item) => ({ name: item.getAttribute("aria-label") ?? item.textContent?.trim().slice(0, 40), box: item.getBoundingClientRect() }))
      .filter(({ box }) => box.width < 44 || box.height < 43.5 || box.right > window.innerWidth + 1)
      .map(({ name, box }) => `${name} ${Math.round(box.width)}x${Math.round(box.height)} ends at ${Math.round(box.right)}`));
  const sideways = () => page.evaluate(() => document.documentElement.scrollWidth - window.innerWidth);

  expect(await tooSmall("main")).toEqual([]);
  expect(await sideways()).toBeLessThanOrEqual(0);
  await filterButton(page).click();
  await expect(filters(page).getByText(long)).toBeVisible();
  expect(await tooSmall('[role="dialog"][aria-label="Filters"]')).toEqual([]);
  await page.keyboard.press("Escape");

  await newTask(page).click();
  await writing(page).click({ timeout: SLOW });
  await page.keyboard.type("Count them");
  expect(await tooSmall('[role="dialog"]')).toEqual([]);
  await window_(page).getByRole("button", { name: "More options" }).click();
  await window_(page).getByTestId("task-chat-composer-context").getByRole("button").first().click();
  const cross = async (name: string) => (await page.getByRole("button", { name }).boundingBox())!;
  expect((await cross("Close selector")).width).toBeGreaterThanOrEqual(44);
  await page.getByRole("button", { name: "Close selector" }).click();
  await window_(page).getByTestId("task-chat-composer-selection").getByRole("button").first().click();
  expect((await cross("Close picker")).width).toBeGreaterThanOrEqual(44);
  await page.getByRole("button", { name: "Close picker" }).click();
  await cancel(page).click();

  // Large letters, as a browser with a large smallest size draws them: each line is at least as high as its letters, the
  // row's button goes to a line of its own so that the title keeps the width, and the empty window's question stays in
  // its field.
  await page.addStyleTag({ content: ".ft-row b, .ft-row small, .fl-new-task-foot p, .fl-new-task .fl-sheet-head :is(h2, button) { font-size: 32px !important; }" });
  await newTask(page).click();
  await expect(writing(page)).toBeVisible();
  // The title of the window keeps clear of Cancel and Start, before and after the other fields are asked for.
  const clear = () => window_(page).locator(".fl-sheet-head").evaluate((head) => {
    const title = head.querySelector("h2")!;
    const words = document.createRange();
    words.selectNodeContents(title);
    const text = words.getBoundingClientRect();
    return title.scrollWidth <= title.clientWidth + 1 && Array.from(head.querySelectorAll("button")).every((button) => {
      const box = button.getBoundingClientRect();
      return text.right <= box.left || text.left >= box.right || text.bottom <= box.top || text.top >= box.bottom;
    });
  });
  await expect.poll(clear).toBe(true);
  await window_(page).getByRole("button", { name: "More options" }).click();
  await expect.poll(clear).toBe(true);
  await cancel(page).click();
  await newTask(page).click();
  for (const line of [page.locator(".ft-row b"), page.locator(".ft-row small"), page.locator(".fl-new-task-foot p")]) {
    expect(await line.first().evaluate((item) => parseFloat(getComputedStyle(item).lineHeight))).toBeGreaterThanOrEqual(32);
  }
  await cancel(page).click();

  // With the row's own letters that large, its button goes to a line of its own, and the title keeps the row's width.
  await page.addStyleTag({ content: ".ft-row, [data-testid='task-chat-composer-input'], [data-testid='task-chat-composer-input'] ~ *, [data-editor-autocomplete-anchor] :is(p, div) { font-size: 32px !important; line-height: 46px !important; }" });
  const title = rows(page).first();
  const button = list(page).getByRole("button", { name: "Archive" }).first();
  await expect.poll(async () => {
    const [link, archive] = [(await title.boundingBox())!, (await button.boundingBox())!];
    return archive.y >= link.y + link.height - 1;
  }).toBe(true);
  // The empty window's question stays inside its writing field.
  await page.getByRole("textbox", { name: "Search tasks" }).blur();
  await newTask(page).click();
  await writing(page).press("ControlOrMeta+a");
  await writing(page).press("Backspace");
  const question = window_(page).getByText("What should get done?");
  await expect(question).toBeVisible();
  await expect.poll(async () => {
    const [words, field] = [(await question.boundingBox())!, (await window_(page).locator("[data-editor-autocomplete-anchor]").boundingBox())!];
    return words.y + words.height <= field.y + field.height + 1;
  }).toBe(true);
});

/** Three tasks of the member's that somebody else has written on, so that each is unread in Mine. */
async function unreadTasks(float: Float) {
  await team(float);
  for (const title of ["Count the returns", "Paint the door", "Buy the paint"]) {
    const made = await task(float.member, float, title);
    await float.owner.ok("POST", `/api/issues/${made.id}/comments`, { body: "Please look at this." });
  }
}
const unread = (page: Page) => rows(page).getByRole("img", { name: "Unread" });
const picked = (page: Page) => list(page).locator(".ft-item[data-selected]");

test("Tasks: in Mine the keys move, open, mark read and unread, archive and take back", async ({ float }, testInfo) => {
  await unreadTasks(float);
  const page = await openTasks(float.member, "Mine");
  await expect(unread(page)).toHaveCount(3, { timeout: SLOW });
  await page.keyboard.press("/");
  await expect(search(page)).toBeFocused();
  await search(page).blur();

  await page.keyboard.press("j");
  await expect(picked(page)).toHaveCount(1);
  const name = () => picked(page).locator("b").innerText();
  const one = await name();
  await page.keyboard.press("j");
  const two = await name();
  expect(two).not.toBe(one);
  await page.keyboard.press("k");
  await expect(picked(page).locator("b")).toHaveText(one);
  await page.keyboard.press("ArrowDown");
  await expect(picked(page).locator("b")).toHaveText(two);
  await picture(page, testInfo, "picked");

  await page.keyboard.press("r");
  await expect(unread(page)).toHaveCount(2, { timeout: SLOW });
  await page.reload();
  await expect(unread(page)).toHaveCount(2, { timeout: SLOW });
  await expect(row(page, two).getByRole("img", { name: "Unread" })).toHaveCount(0);
  await page.keyboard.press("j");
  await page.keyboard.press("j");
  await expect(picked(page).locator("b")).toHaveText(two);
  await page.keyboard.press("Shift+U");
  await expect(unread(page)).toHaveCount(3, { timeout: SLOW });

  await page.keyboard.press("e");
  await expect(rows(page)).toHaveCount(2, { timeout: SLOW });
  await expect(row(page, two)).toHaveCount(0);
  await page.keyboard.press("u");
  await expect(rows(page)).toHaveCount(3, { timeout: SLOW });
  await expect(row(page, two)).toBeVisible();
  // A letter typed into the search is only a letter.
  await search(page).press("e");
  await expect(search(page)).toHaveValue("e");
  await search(page).fill("");
  await search(page).blur();
  await expect(rows(page)).toHaveCount(3, { timeout: SLOW });

  // As today, a key acts on the row under the pointer.
  if (!isPhone(testInfo)) {
    await row(page, "Buy the paint").hover();
    const before = await unread(page).count();
    const marked = await row(page, "Buy the paint").getByRole("img", { name: "Unread" }).count();
    await page.keyboard.press(marked ? "r" : "Shift+U");
    await expect(unread(page)).toHaveCount(before + (marked ? -1 : 1), { timeout: SLOW });
    await page.mouse.move(0, 0);
  }

  // Enter opens the picked task, and its page knows that it came from Mine.
  await page.keyboard.press("j");
  const opened = await name();
  await page.keyboard.press("Enter");
  await expect(page).toHaveURL(/\/issues\/[A-Z]+-\d+/, { timeout: SLOW });
  await expect(page.getByRole("main").getByText(opened).filter({ visible: true }).first()).toBeVisible({ timeout: SLOW });
  await page.getByRole("button", { name: "More task actions" }).filter({ visible: true }).first().click({ timeout: SLOW });
  await expect(page.getByRole("button", { name: "Archive from inbox" }).filter({ visible: true }).first()).toBeVisible();
});

test("Tasks: in Mine the keys mean the row that is lit, wherever one was before", async ({ float }, testInfo) => {
  const { member } = float;
  await unreadTasks(float);
  const page = await openTasks(member, "All");
  await expect(rows(page)).toHaveCount(3, { timeout: SLOW });
  const line = (title: string) => list(page).locator(".ft-item", { hasText: title });
  const name = () => picked(page).locator("b").innerText();

  // Straight from the button that shows Mine: J lights a row, and Enter opens that one.
  await view(page, "Mine").click();
  await expect(unread(page)).toHaveCount(3, { timeout: SLOW });
  await page.keyboard.press("j");
  const first = await name();
  // One can see which row it is: its ground differs from the next one's.
  const ground = async (title: string) => {
    const box = (await line(title).boundingBox())!;
    return (await page.screenshot({ clip: { x: box.x + box.width / 2, y: box.y + 5, width: 4, height: 1 }, scale: "css" })).toString("base64");
  };
  const second = await rows(page).nth(1).locator("b").innerText();
  const third = await rows(page).nth(2).locator("b").innerText();
  await expect.poll(async () => await ground(first) === await ground(second)).toBe(false);
  expect(await ground(second)).toBe(await ground(third));
  await picture(page, testInfo, "lit-row");
  await page.keyboard.press("Enter");
  await expect(page).toHaveURL(/\/issues\/[A-Z]+-\d+/, { timeout: SLOW });
  await expect(page.getByRole("main").getByText(first).filter({ visible: true }).first()).toBeVisible({ timeout: SLOW });

  // From a row's own Archive button: J goes on, and Enter opens the lit row. The older button isn't pressed.
  await page.goto(float.url("/issues?view=mine"));
  await expect(rows(page)).toHaveCount(3, { timeout: SLOW });
  const archive = line(first).getByRole("button", { name: "Archive" });
  await archive.focus();
  await page.keyboard.press("j");
  await page.keyboard.press("j");
  await expect(picked(page).locator("b")).toHaveText(second);
  // Shift+Tab and Tab take the light along.
  await archive.focus();
  await page.keyboard.press("Shift+Tab");
  await expect(picked(page).locator("b")).toHaveText(first);
  await page.keyboard.press("j");
  await expect(picked(page).locator("b")).toHaveText(second);
  await page.keyboard.press("Enter");
  await expect(page).toHaveURL(/\/issues\/[A-Z]+-\d+/, { timeout: SLOW });
  await expect(page.getByRole("main").getByText(second).filter({ visible: true }).first()).toBeVisible({ timeout: SLOW });
  await page.goto(float.url("/issues?view=mine"));
  await expect(rows(page)).toHaveCount(3, { timeout: SLOW });

  // In the lit row Tab and Enter press its Archive, and the next row is lit and has the keyboard.
  await page.keyboard.press("j");
  while (!await archive.evaluate((button) => button === document.activeElement)) await page.keyboard.press("Tab");
  await page.keyboard.press("Enter");
  await expect(rows(page)).toHaveCount(2, { timeout: SLOW });
  await expect(picked(page).locator("b")).toHaveText(second);
  await expect(line(second).locator("a.ft-row")).toBeFocused();
});

test("Tasks: in Mine U brings back one after the other, also when the list is filtered", async ({ float }, testInfo) => {
  const { member } = float;
  await team(float);
  const shop = await project(float, "Shop");
  const inside = await task(member, float, "Sweep the shop", { projectId: shop.id });
  const outside = await task(member, float, "Call the bank");
  await task(member, float, "Order the boxes", { projectId: shop.id });
  const page = await openTasks(member, "Mine");
  await expect(rows(page)).toHaveCount(3, { timeout: SLOW });
  const restored: string[] = [];
  page.on("request", (request) => { if (request.method() === "DELETE" && /inbox-archive/.test(request.url())) restored.push(request.url().match(/issues\/([^/]+)/)![1]!); });
  const putAway = async (title: string, left: number) => {
    const button = list(page).locator(".ft-item", { hasText: title }).getByRole("button", { name: "Archive" });
    if (isPhone(testInfo)) await button.tap();
    else {
      await row(page, title).hover();
      await button.click();
    }
    await expect(rows(page)).toHaveCount(left, { timeout: SLOW });
  };
  await putAway("Sweep the shop", 2);
  await putAway("Call the bank", 1);
  await page.keyboard.press("u");
  await expect(row(page, "Call the bank")).toBeVisible({ timeout: SLOW });

  // The search hides the one that's back. U still goes on to the older one.
  await search(page).fill("Order");
  await expect(rows(page)).toHaveCount(1, { timeout: SLOW });
  await search(page).blur();
  await page.keyboard.press("u");
  await expect.poll(() => restored.length, { timeout: SLOW }).toBe(2);
  expect(restored).toEqual([outside.id, inside.id]);
  await search(page).fill("");
  await expect(rows(page)).toHaveCount(3, { timeout: SLOW });
  // Archived inside a search: U brings back that one, and only then the older one.
  await putAway("Sweep the shop", 2);
  await search(page).fill("bank");
  await expect(rows(page)).toHaveCount(1, { timeout: SLOW });
  await putAway("Call the bank", 0);
  await search(page).fill("");
  await expect(row(page, "Order the boxes")).toBeVisible({ timeout: SLOW });
  await search(page).blur();
  await page.keyboard.press("u");
  await expect.poll(() => restored.slice(2), { timeout: SLOW }).toEqual([outside.id]);
  await expect(row(page, "Call the bank")).toBeVisible({ timeout: SLOW });
  await page.keyboard.press("u");
  await expect.poll(() => restored.slice(2), { timeout: SLOW }).toEqual([outside.id, inside.id]);
  await expect(rows(page)).toHaveCount(3, { timeout: SLOW });

  // On a slow server U waits for the one that is still going. The older one stays away.
  await putAway("Sweep the shop", 2);
  await page.route(/\/inbox-archive$/, async (route) => { await new Promise((resolve) => { setTimeout(resolve, 1_500); }); await route.continue(); });
  const going = page.waitForResponse((response) => response.request().method() === "POST" && response.url().includes(`${outside.id}/inbox-archive`));
  const slow = list(page).locator(".ft-item", { hasText: "Call the bank" }).getByRole("button", { name: "Archive" });
  if (!isPhone(testInfo)) await row(page, "Call the bank").hover();
  await slow.dispatchEvent("click");
  await page.keyboard.press("u");
  await going;
  await expect.poll(() => restored.slice(4), { timeout: SLOW }).toEqual([outside.id]);
  await expect(row(page, "Call the bank")).toBeVisible({ timeout: SLOW });
  await expect(row(page, "Sweep the shop")).toHaveCount(0);
  await page.unroute(/\/inbox-archive$/);
  await page.keyboard.press("u");
  await expect(rows(page)).toHaveCount(3, { timeout: SLOW });
  // Nothing is left to bring back.
  await search(page).blur();
  await page.keyboard.press("u");
  await page.waitForTimeout(500);
  expect(restored).toHaveLength(6);
});

test("Tasks: in Mine U goes on to the older task when the newest was deleted meanwhile", async ({ float }, testInfo) => {
  const { admin, member } = float;
  await team(float);
  await task(member, float, "Sweep the shop");
  const gone = await task(member, float, "Count the spoons");
  await task(member, float, "Call the bank");
  const page = await openTasks(member, "Mine");
  await expect(rows(page)).toHaveCount(3, { timeout: SLOW });
  for (const [title, left] of [["Sweep the shop", 2], ["Count the spoons", 1]] as const) {
    const button = list(page).locator(".ft-item", { hasText: title }).getByRole("button", { name: "Archive" });
    if (isPhone(testInfo)) await button.tap();
    else {
      await row(page, title).hover();
      await button.click();
    }
    await expect(rows(page)).toHaveCount(left, { timeout: SLOW });
  }
  await admin.ok("DELETE", `/api/issues/${gone.id}`);
  await page.keyboard.press("u");
  const refused = page.getByText("Restore failed");
  await expect(refused).toBeVisible({ timeout: SLOW });
  // One press later, when that has passed, comes the older one.
  await expect(refused).toHaveCount(0, { timeout: SLOW });
  await page.keyboard.press("u");
  await expect(row(page, "Sweep the shop")).toBeVisible({ timeout: SLOW });
  await expect(refused).toHaveCount(0);
  await expect(rows(page)).toHaveCount(2);
});

test("Tasks: in Mine the keys mean the row under a resting pointer, and a refused swipe gives its row back", async ({ float }, testInfo) => {
  const { member } = float;
  await team(float);
  for (const title of ["Alpha", "Bravo", "Charlie"]) await task(member, float, title);
  const page = await openTasks(member, "Mine");
  await expect(rows(page)).toHaveCount(3, { timeout: SLOW });
  const line = (title: string) => list(page).locator(".ft-item", { hasText: title });
  if (!isPhone(testInfo)) {
    const second = await rows(page).nth(1).locator("b").innerText();
    await row(page, second).hover();
    const where = (await row(page, second).boundingBox())!;
    const resting = where.y + where.height / 2;
    await page.mouse.move(where.x + where.width / 2, resting);
    await page.mouse.move(where.x + where.width / 2 + 1, resting);
    // The list takes in a new task by itself, and another row slides under the pointer.
    await task(float.owner, float, "Delta", { assigneeUserId: member.id });
    await expect(rows(page)).toHaveCount(4, { timeout: SLOW });
    // The browser lights it at its next frames, without a move of the mouse.
    const lit = list(page).locator(".ft-item:hover b");
    await expect(lit).not.toHaveText(second, { timeout: SLOW });
    for (const left of [3, 2]) {
      const name = await lit.innerText();
      await page.keyboard.press("e");
      await expect(rows(page)).toHaveCount(left, { timeout: SLOW });
      await expect(row(page, name)).toHaveCount(0);
      await expect(lit).not.toHaveText(name, { timeout: SLOW });
    }
    return;
  }
  // A finger swipes the row away, and the server says no.
  await page.route(/\/inbox-archive$/, (route) => route.fulfill({ status: 403, json: { error: "Not allowed" } }));
  const box = (await line("Bravo").boundingBox())!;
  const touch = await page.context().newCDPSession(page);
  const y = box.y + box.height / 2;
  await touch.send("Input.dispatchTouchEvent", { type: "touchStart", touchPoints: [{ x: box.x + box.width * 0.7, y }] });
  for (const part of [0.6, 0.45, 0.3, 0.15]) await touch.send("Input.dispatchTouchEvent", { type: "touchMove", touchPoints: [{ x: box.x + box.width * part, y }] });
  const refused = page.waitForResponse((response) => response.url().endsWith("/inbox-archive"));
  await touch.send("Input.dispatchTouchEvent", { type: "touchEnd", touchPoints: [] });
  await refused;
  await expect(page.getByText("Archive failed")).toBeVisible();
  await expect.poll(async () => (await line("Bravo").boundingBox())?.height ?? 0).toBeGreaterThan(40);
});

test("Tasks: in Mine the blue dot marks one task read, and the menu marks all after asking", async ({ float }, testInfo) => {
  await unreadTasks(float);
  const page = await openTasks(float.member, "Mine");
  await expect(unread(page)).toHaveCount(3, { timeout: SLOW });
  const dot = list(page).locator(".ft-item", { hasText: "Paint the door" }).getByRole("button", { name: "Mark as read" });
  // A finger needs 44 px, also on the dot.
  if (isPhone(testInfo)) expect((await dot.boundingBox())!.width).toBeGreaterThanOrEqual(44);
  await dot.click();
  await expect(unread(page)).toHaveCount(2, { timeout: SLOW });
  expect(address(page)).toBe("mine");

  await more(page).click();
  await page.getByRole("menuitem", { name: "Mark all as read" }).click();
  const ask = page.getByRole("dialog", { name: "Mark all as read?" });
  await expect(ask).toContainText("This will mark 2 unread tasks as read.");
  await picture(page, testInfo, "mark-all");
  await ask.getByRole("button", { name: "Cancel" }).click();
  await expect(more(page)).toBeFocused();
  await expect(unread(page)).toHaveCount(2);
  await more(page).click();
  await page.getByRole("menuitem", { name: "Mark all as read" }).click();
  await ask.getByRole("button", { name: "Mark all" }).click();
  await expect(unread(page)).toHaveCount(0, { timeout: SLOW });
  await page.reload();
  await expect(rows(page)).toHaveCount(3, { timeout: SLOW });
  await expect(unread(page)).toHaveCount(0);
  await more(page).click();
  await expect(page.getByRole("menuitem", { name: "Mark all as read" })).toHaveAttribute("data-disabled", "");
});

test("Tasks: a task is archived without a swipe, by the keyboard and by a press", async ({ float }, testInfo) => {
  await team(float);
  await task(float.member, float, "Water the plants");
  await task(float.member, float, "Return the keys");
  const page = await openTasks(float.member, "All");
  await expect(rows(page)).toHaveCount(2, { timeout: SLOW });
  const line = (title: string) => list(page).locator(".ft-item", { hasText: title });
  // By keyboard: Tab from the row reaches its button.
  await row(page, "Water the plants").focus();
  await page.keyboard.press("Tab");
  await expect(line("Water the plants").getByRole("button", { name: "Archive" })).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(line("Water the plants").getByRole("button", { name: "Unarchive" })).toBeVisible({ timeout: SLOW });
  // By a press: a finger on a phone, the pointer on a computer.
  const button = line("Return the keys").getByRole("button", { name: "Archive" });
  if (isPhone(testInfo)) await button.tap();
  else {
    await row(page, "Return the keys").hover();
    await button.click();
  }
  await expect(line("Return the keys").getByRole("button", { name: "Unarchive" })).toBeVisible({ timeout: SLOW });
  await view(page, "Mine").click();
  await expect(list(page).getByRole("heading", { name: "Nothing here" })).toBeVisible({ timeout: SLOW });
});
