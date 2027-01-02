import { expect, test, type Float } from "./float.shared";
import type { Locator, Page, Request } from "@playwright/test";

// The frame around every page on a computer: the sidebar with the organization and Search on top, the pages, the recent
// tasks and the profile. Each test takes a person through it from a page, the way people get there. What a page draws
// itself is that page's own journey: here only the frame is looked at, so that a page may change its looks.

const SLOW = { timeout: 45_000 };
const main = (page: Page) => page.getByRole("main");
const sidebar = (page: Page) => page.locator(".sidebar-shell");
const list = (page: Page) => page.getByRole("navigation", { name: "Workspace navigation" });
const row = (page: Page, name: string) => list(page).getByRole("link", { name, exact: true });
const search = (page: Page) => page.getByRole("dialog", { name: "Search", exact: true });
const field = (page: Page) => search(page).getByRole("combobox", { name: "Search" });
const searchButtons = (page: Page) => page.getByRole("button", { name: "Search", exact: true });
const markedRows = (page: Page) => sidebar(page).locator('[aria-current="page"]');

async function arrive(page: Page) {
  await expect(main(page)).toBeVisible(SLOW);
  await expect(row(page, "Tasks")).toBeVisible(SLOW);
}
/** Opens Search with the keys, types the words and opens the find of this name. */
async function find(page: Page, words: string, name: RegExp) {
  await page.keyboard.press("Control+k");
  await field(page).fill(words);
  await search(page).getByRole("option", { name }).first().click();
  await expect(search(page)).toHaveCount(0);
}
/** In the window for a new task: writes it and sends it off. The button says "Start" when an agent begins at once. */
async function writeTask(page: Page, title: string) {
  const window = page.getByRole("dialog", { name: "New task" });
  await window.getByRole("textbox").first().fill(title);
  await window.getByRole("button", { name: /^(Create task|Create|Start)$/ }).click();
  return window;
}

type Made = { id: string; name: string };
const made = (float: Float, what: string, data: object) => float.admin.ok<Made>("POST", `/api/companies/${float.company.id}/${what}`, data);
/** An agent whose work is a small program that ends at once: no AI answers in these journeys. */
const agent = (float: Float, name: string) => made(float, "agents", {
  name, adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", "process.exit(0)"], graceSec: 1 },
  runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
});
/** The member's own main agent, Pia. The first agent of a company becomes its maker's, so one is made before. */
async function mainAgentForTheMember(float: Float) {
  await agent(float, "Baker");
  const pia = await agent(float, "Pia");
  await float.admin.ok("PUT", `/api/companies/${float.company.id}/primary-agents/${encodeURIComponent(float.member.id)}`, { primaryAgentId: pia.id });
}
type Task = { id: string; title: string; identifier: string };
const tasks = (float: Float) => float.owner.ok<Task[]>("GET", `/api/companies/${float.company.id}/issues`);

// The phone has a frame of its own, and that has its own journey.
test.skip(({ isMobile }) => isMobile, "a phone has another frame");

test("a member goes through the pages and starts a task on one of them", async ({ float }) => {
  await made(float, "projects", { name: "Winter menu" });
  await mainAgentForTheMember(float);
  await agent(float, "Oven watch");
  const page = await float.member.open("/issues");
  await arrive(page);

  // From top to bottom: the organization, Search, the pages, the person.
  const order = [
    sidebar(page).getByRole("button", { name: `Open ${float.company.name} organization switcher` }),
    sidebar(page).getByRole("button", { name: "Search", exact: true }),
    ...["Inbox", "Projects", "Tasks", "Agents", "Routines", "Dashboard"].map((name) => row(page, name)),
    sidebar(page).getByRole("button", { name: "Open account menu" }),
  ];
  let above = 0;
  for (const part of order) {
    await expect(part).toBeVisible();
    const { y } = (await part.boundingBox())!;
    expect(y).toBeGreaterThan(above);
    above = y;
  }
  await row(page, "Agents").click();
  await expect(page).toHaveURL(/\/agents\/all$/);
  await expect(markedRows(page)).toHaveText(["Agents"]);
  await row(page, "Tasks").click();
  await expect(page).toHaveURL(/\/issues(\?|$)/);
  await expect(markedRows(page)).toHaveText(["Tasks"]);

  // New task stands on the pages: on Tasks, an agent and a project. The sidebar has none, on the row of Tasks neither.
  const newTask = main(page).getByRole("button", { name: /^New task$/i }).filter({ visible: true }).first();
  await expect(newTask).toBeVisible(SLOW);
  await expect(sidebar(page).getByRole("button", { name: "New task" })).toHaveCount(0);
  for (const name of ["Oven watch", "Winter menu"]) {
    await find(page, name, new RegExp(`^${name}`));
    await expect(main(page).getByRole("heading", { name })).toBeVisible(SLOW);
    await expect(newTask).toBeVisible();
  }
  await newTask.click();
  await expect(await writeTask(page, "Order rye flour")).toBeHidden(SLOW);
  await expect.poll(async () => (await tasks(float)).map((task) => task.title)).toEqual(["Order rye flour"]);

  // It has a row under the recent ones, also after a reload. On the task only that row is marked, not Tasks as well.
  await page.reload();
  await arrive(page);
  const recent = list(page).getByRole("region", { name: "Recents" }).getByRole("link", { name: /Order rye flour$/ });
  await recent.click();
  await expect(main(page).getByRole("heading", { name: "Order rye flour" })).toBeVisible(SLOW);
  await expect(markedRows(page)).toHaveCount(1);
  await expect(recent).toHaveAttribute("aria-current", "page");
});

test("a reader finds a task, and is told when he may not make one", async ({ float }) => {
  const task = await float.member.ok<Task>("POST", `/api/companies/${float.company.id}/issues`, { title: "Order rye flour" });
  const page = await float.reader.open("/projects");
  await arrive(page);
  await searchButtons(page).click();
  await field(page).fill("rye");
  await search(page).getByRole("option", { name: /Order rye flour/ }).click();
  await expect(page).toHaveURL(new RegExp(`/issues/${task.identifier}$`));
  await find(page, "new task", /^New task$/);
  const window = await writeTask(page, "Not mine to make");
  // What he wrote stays, with the reason beside it.
  await expect(window.getByRole("alert")).toContainText("Viewer access is read-only");
  await expect(window.getByRole("textbox").first()).toHaveText("Not mine to make");
  expect(await float.reader.status("POST", `/api/companies/${float.company.id}/issues`, { title: "Not mine to make" })).toBe(403);
  expect((await tasks(float)).map((each) => each.title)).toEqual(["Order rye flour"]);
});

test("Search opens at the top left, finds, pins and asks", async ({ float }) => {
  await mainAgentForTheMember(float);
  const task = await float.owner.ok<Task>("POST", `/api/companies/${float.company.id}/issues`, { title: "Order rye flour" });
  const page = await float.member.open("/projects");
  await arrive(page);

  // The button and both keys open the same window, at the left under the organization, ready to type.
  const button = searchButtons(page);
  for (const open of [() => button.click(), () => page.keyboard.press("Control+k"), () => page.keyboard.press("Meta+k")]) {
    await open();
    await expect(field(page)).toBeFocused();
    const box = (await search(page).boundingBox())!;
    expect(box.x).toBeLessThan(40);
    expect(box.y).toBeLessThan(100);
    await page.keyboard.press("Escape");
    await expect(search(page)).toHaveCount(0);
  }
  await expect(button).toBeFocused();
  // Closed and opened again at once, the new window has the focus, and what is typed arrives.
  for (let again = 0; again < 10; again += 1) {
    await page.keyboard.press("Control+k");
    await expect(field(page)).toBeFocused();
    await page.keyboard.press("Escape");
    await page.keyboard.press("Control+k");
    await page.keyboard.press("r");
    await expect(field(page)).toHaveValue("r");
    await expect(field(page)).toBeFocused();
    await page.keyboard.press("Escape");
    await expect(search(page)).toHaveCount(0);
    await expect(button).toBeFocused();
  }

  // Over one of the app's menus, and over the menu inside the person's: they go, Search gets what is typed, and the
  // keyboard ends on a button that is there.
  for (const [menu, inside, back] of [[/organization switcher$/, "", /organization switcher$/], ["Open account menu", "", "Search"], ["Open account menu", "Appearance", "Search"]] as const) {
    await sidebar(page).getByRole("button", { name: menu }).click();
    await expect(page.locator('[role="menu"], [role="dialog"]')).toHaveCount(1);
    if (inside) await page.getByRole("dialog", { name: "Account" }).getByRole("button", { name: inside }).press("Enter");
    if (inside) await expect(page.getByRole("menuitemradio").first()).toBeFocused();
    await page.keyboard.press("Control+k");
    await expect(field(page)).toBeFocused();
    await expect(page.locator('[role="menu"], [role="dialog"]')).toHaveCount(1);
    await page.keyboard.type("rye");
    await expect(field(page)).toHaveValue("rye");
    await page.keyboard.press("Escape");
    await expect(search(page)).toHaveCount(0);
    await expect(page.getByRole("button", { name: back, exact: true })).toBeFocused();
  }

  // With nothing opened yet it offers the pages. Return opens the first find.
  await page.keyboard.press("Control+k");
  await expect(search(page).getByRole("group", { name: "Pages" }).getByRole("option", { name: "Tasks" })).toBeVisible();
  await page.keyboard.type("rye");
  await expect(search(page).getByRole("option", { name: /Order rye flour/ })).toHaveAttribute("aria-selected", "true");
  await page.keyboard.press("Enter");
  await expect(page).toHaveURL(new RegExp(`/issues/${task.identifier}$`));

  // A pin set in Search is a row of the sidebar, and still is after a reload. Return on the button pins, and opens nothing.
  await page.keyboard.press("Control+k");
  await field(page).fill("rye");
  await expect(search(page).getByRole("option", { name: /Order rye flour/ })).toBeVisible();
  await page.keyboard.press("Tab");
  await expect(search(page).getByRole("button", { name: "Pin Order rye flour" })).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(search(page).getByRole("button", { name: "Unpin Order rye flour" })).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(list(page).getByRole("button", { name: "Reorder pinned Order rye flour" })).toBeAttached();
  await page.reload();
  await expect(list(page).getByRole("button", { name: "Reorder pinned Order rye flour" })).toBeAttached(SLOW);
  await page.keyboard.press("Control+k");
  await search(page).getByRole("group", { name: "Pinned" }).getByRole("button", { name: "Unpin Order rye flour" }).click();
  await page.keyboard.press("Escape");
  await expect(list(page).getByRole("button", { name: "Reorder pinned Order rye flour" })).toHaveCount(0);

  // Return without a find sends nothing to anybody: it opens the full search page.
  const question = "Did the ovens cool down";
  await page.keyboard.press("Control+k");
  await field(page).fill(question);
  await expect(search(page).getByText("Nothing has this name")).toBeVisible();
  await page.keyboard.press("Enter");
  await expect(page).toHaveURL(/\/search\?q=Did/);
  expect((await tasks(float)).map((each) => each.title)).toEqual(["Order rye flour"]);
  // Only a press on her agent's row sends it, and it stands in the chat for good.
  await page.keyboard.press("Control+k");
  await field(page).fill(question);
  await search(page).getByRole("button", { name: `Ask Pia: “${question}”` }).click();
  await expect(page).toHaveURL(/\/chats\/pia/, SLOW);
  await expect(search(page)).toHaveCount(0);
  await expect(main(page).getByText(question).first()).toBeVisible(SLOW);
  await page.reload();
  await expect(main(page).getByText(question).first()).toBeVisible(SLOW);
});

test("what is typed into Search is never lost, and never goes elsewhere", async ({ float }) => {
  await mainAgentForTheMember(float);
  const fennel = await float.owner.ok<Task>("POST", `/api/companies/${float.company.id}/issues`, { title: "Fennel chutney" });
  await float.owner.ok("PATCH", `/api/issues/${fennel.id}`, { status: "done" });
  const page = await float.member.open("/projects");
  await arrive(page);
  const newTask = page.getByRole("dialog", { name: "New task" });
  const ask = search(page).getByRole("button", { name: /^(Ask Pia:|Sending)/ });

  // The very first letters are Search's, also while its file is still on the way, and over a menu that has to close first.
  let letItArrive = () => {};
  const held = new Promise<void>((resolve) => { letItArrive = resolve; });
  await page.route(/FloatSearch/, async (route) => { await held; await route.continue(); });
  await page.keyboard.press("Control+k");
  await page.keyboard.type("cinnamom");
  await page.keyboard.press("Backspace");
  letItArrive();
  await page.keyboard.type("n");
  await expect(field(page)).toHaveValue("cinnamon");
  await page.keyboard.press("Escape");
  for (let again = 0; again < 5; again += 1) {
    await sidebar(page).getByRole("button", { name: /organization switcher$/ }).click();
    await expect(page.getByRole("menu")).toBeVisible();
    await page.keyboard.press("Control+k");
    await page.keyboard.type("cinnamon");
    await expect(field(page)).toHaveValue("cinnamon");
    await page.keyboard.press("Escape");
    await expect(page.locator('[role="menu"], [role="dialog"]')).toHaveCount(0);
  }
  await expect(newTask).toHaveCount(0);

  // An operator of the search page counts: the finished task isn't one to do, so Return opens the search page. With Ctrl it
  // always does, also when a find is marked.
  for (const [words, keys, address] of [["Fennel status:todo", "Enter", /\/search\?q=Fennel&status=todo/], ["Fennel", "Control+Enter", /\/search\?q=Fennel$/]] as const) {
    await page.keyboard.press("Control+k");
    await field(page).fill(words);
    await expect(search(page).getByRole("option", { name: /Fennel chutney/ })).toBeVisible();
    await page.keyboard.press(keys);
    await expect(page).toHaveURL(address);
    await page.goBack();
    await expect(page).toHaveURL(/\/projects$/);
  }

  // Without a connection nothing else comes up under other words, and Return opens the search page with them.
  await page.keyboard.press("Control+k");
  await field(page).fill("Fennel");
  await expect(search(page).getByRole("option", { name: /Fennel chutney/ })).toBeVisible();
  await page.context().setOffline(true);
  await field(page).fill("Tamarind");
  await expect(search(page).getByText("Tasks can’t be looked up right now")).toBeVisible();
  await expect(search(page).getByRole("option")).toHaveText(["Search everywhere for “Tamarind”"]);
  await expect(search(page).getByText("Nothing has this name")).toHaveCount(0);
  await page.context().setOffline(false);
  await expect(search(page).getByText("Nothing has this name")).toBeVisible(SLOW);
  await page.keyboard.press("Enter");
  await expect(page).toHaveURL(/\/search\?q=Tamarind$/);

  // A question whose answer takes long: what is typed meanwhile stays, and closing Search and opening it again changes nothing.
  type Answer = "send" | "lose";
  const waiting: ((answer: Answer) => void)[] = [];
  await page.route((url) => /\/api\/issues\/[^/]+\/comments$/.test(url.pathname), async (route) => {
    if (route.request().method() !== "POST") return route.fallback();
    const answer = await new Promise<Answer>((resolve) => waiting.push(resolve));
    await (answer === "send" ? route.continue() : route.abort());
  });
  const answerNext = async (answer: Answer) => {
    await expect.poll(() => waiting.length).toBe(1);
    waiting.shift()!(answer);
  };
  const press = async (question: string) => {
    await field(page).fill(question);
    await ask.click();
    await expect(ask).toHaveText(`Sending “${question}”…`);
    await expect(field(page)).toBeFocused();
  };
  // The page behind an open window isn't there for the ear, so it's looked for by its place.
  const behind = page.locator("#main-content");
  await page.keyboard.press("Control+k");
  await press("Is the oven clean");
  await field(page).fill("Who has the keys");
  await answerNext("send");
  await expect(page).toHaveURL(/\/chats\/pia/, SLOW);
  await expect(behind.getByText("Is the oven clean").first()).toBeVisible(SLOW);
  await expect(ask).toHaveText("Ask Pia: “Who has the keys”");
  await expect(field(page)).toHaveValue("Who has the keys");
  await expect(field(page)).toBeFocused();
  await ask.click();
  await page.keyboard.press("Escape");
  await expect(search(page)).toHaveCount(0);
  await page.keyboard.press("Control+k");
  await page.keyboard.type("Where is the sieve");
  await answerNext("send");
  await expect(behind.getByText("Who has the keys").first()).toBeVisible(SLOW);
  await expect(field(page)).toHaveValue("Where is the sieve");

  // Without an answer a question stays too: beside the new one, and also when Search was closed meanwhile. It can be sent again.
  await press("Where is the sieve");
  await field(page).fill("Is there salt");
  await answerNext("lose");
  const unsent = search(page).getByRole("alert");
  await expect(unsent).toContainText("Perhaps not sent to Pia: “Where is the sieve”");
  await expect(field(page)).toHaveValue("Is there salt");
  await unsent.getByRole("button", { name: "Send again" }).click();
  await page.keyboard.press("Escape");
  await answerNext("lose");
  await expect(page.getByText("Perhaps your message to Pia wasn’t sent")).toBeVisible();
  await page.keyboard.press("Control+k");
  await expect(unsent).toContainText("Perhaps not sent to Pia: “Where is the sieve”");
  await unsent.getByRole("button", { name: "Send again" }).click();
  await answerNext("send");
  await expect(unsent).toHaveCount(0);
  await expect(behind.getByText("Where is the sieve").first()).toBeVisible(SLOW);
  // Unchanged, the same row sends it again.
  await press("Is there salt");
  await answerNext("lose");
  await expect(unsent).toHaveText("Perhaps the message wasn’t sent. Press the row again to retry.");
  await ask.click();
  await answerNext("send");
  await expect(search(page)).toHaveCount(0);
  await page.reload();
  for (const question of ["Is the oven clean", "Who has the keys", "Where is the sieve", "Is there salt"]) {
    await expect(main(page).getByText(question, { exact: true })).toHaveCount(1, SLOW);
  }
});

test("what is pasted while Search is still on its way goes into Search, not into the page behind", async ({ float }) => {
  const rye = await float.owner.ok<Task>("POST", `/api/companies/${float.company.id}/issues`, { title: "Order rye flour" });
  const page = await float.member.open(`/issues/${rye.identifier}`);
  const draft = main(page).getByTestId("task-chat-composer-input").last().getByRole("textbox");
  await draft.click(SLOW);
  await page.keyboard.type("Tamarind syrup");
  await page.keyboard.press("ControlOrMeta+a");
  await page.keyboard.press("ControlOrMeta+x");
  await page.keyboard.type("Two sacks are enough");
  await expect(draft).toHaveText("Two sacks are enough");

  let letItArrive = () => {};
  const held = new Promise<void>((resolve) => { letItArrive = resolve; });
  await page.route(/FloatSearch/, async (route) => { await held; await route.continue(); });
  // The page's own keys rest meanwhile, too: this one would send the message.
  await page.keyboard.press("ControlOrMeta+k");
  await page.keyboard.type("Is there ");
  await page.keyboard.press("ControlOrMeta+v");
  await page.keyboard.press("ControlOrMeta+Enter");
  await page.keyboard.press("ControlOrMeta+x");
  await page.keyboard.press("ControlOrMeta+z");
  letItArrive();
  await expect(field(page)).toHaveValue("Is there Tamarind syrup");
  await page.keyboard.press("Escape");
  await expect(search(page)).toHaveCount(0);
  await expect(draft).toHaveText("Two sacks are enough");
  expect(await float.owner.ok<unknown[]>("GET", `/api/issues/${rye.id}/comments`)).toEqual([]);
});

/** The server refuses each message from here on, until the returned function is called. */
async function refuseMessages(page: Page) {
  const comments = (url: URL) => /\/api\/issues\/[^/]+\/comments$/.test(url.pathname);
  await page.route(comments, (route) => (route.request().method() === "POST" ? route.fulfill({ status: 403, json: { error: "Not allowed" } }) : route.fallback()));
  return () => page.unroute(comments);
}

test("a question that wasn't sent stays with the agent it was written to, until it's sent or discarded", async ({ float }) => {
  await mainAgentForTheMember(float);
  const ida = await agent(float, "Ida");
  const page = await float.member.open("/projects");
  await arrive(page);
  const ask = search(page).locator(".fl-ask");
  const unsent = search(page).getByRole("alert");
  const line = (question: string) => unsent.filter({ hasText: `Not sent to Pia: “${question}”` });
  let allow = await refuseMessages(page);
  await page.keyboard.press("Control+k");
  for (const question of ["Is the cellar locked", "Is the oven off"]) {
    await field(page).fill(question);
    await ask.click();
    await expect(unsent.filter({ hasText: "Press the row again to retry" })).toBeVisible();
  }
  await expect(line("Is the cellar locked")).toBeVisible();
  // Other words in the field, and closing Search, take neither of them away.
  await field(page).fill("Pia");
  await expect(unsent).toHaveCount(2);
  await page.keyboard.press("Escape");
  await allow();

  // A later question that is sent leaves them, too.
  await page.keyboard.press("Control+k");
  await expect(unsent).toHaveCount(2);
  await field(page).fill("Is the light on");
  await ask.click();
  await expect(page).toHaveURL(/\/chats\/pia/, SLOW);
  await expect(search(page)).toHaveCount(0);
  await page.keyboard.press("Control+k");
  await expect(line("Is the cellar locked")).toBeVisible();
  await line("Is the oven off").getByRole("button", { name: "Discard" }).click();
  await expect(unsent).toHaveCount(1);
  await expect(field(page)).toBeFocused();
  await page.keyboard.press("Escape");

  // The member gets another main agent. What was meant for Pia still goes to Pia, and new questions to Ida.
  await float.admin.ok("PUT", `/api/companies/${float.company.id}/primary-agents/${encodeURIComponent(float.member.id)}`, { primaryAgentId: ida.id });
  await row(page, "Projects").click();
  await expect(page).toHaveURL(/\/projects$/);
  await page.keyboard.press("Control+k");
  await field(page).fill("Is the cellar locked");
  await expect(ask).toHaveText("Ask Ida: “Is the cellar locked”", SLOW);
  await line("Is the cellar locked").getByRole("button", { name: "Send again" }).click();
  await expect(page).toHaveURL(/\/chats\/pia/, SLOW);
  await expect(page.locator("#main-content").getByText("Is the cellar locked", { exact: true })).toHaveCount(1, SLOW);
  await page.goto(float.url("/chats/ida"));
  await expect(page.getByTestId("task-chat-composer-input").last()).toBeVisible(SLOW);
  await expect(main(page).getByText("Is the cellar locked")).toHaveCount(0);
  await page.keyboard.press("Control+k");
  await expect(field(page)).toBeFocused();
  await expect(unsent).toHaveCount(0);
});

test("the sidebar can be put away, and nothing on the page is lost with it", async ({ float }) => {
  await agent(float, "Oven watch");
  const page = await float.member.open("/agents/all");
  await arrive(page);
  // Its width is the person's own, and the page begins where the column ends.
  const edge = () => page.evaluate(() => ({
    column: Number.parseFloat(document.documentElement.style.getPropertyValue("--float-column")),
    page: document.querySelector("#main-content")!.getBoundingClientRect().left,
  }));
  const narrow = await edge();
  expect(narrow.column).toBeGreaterThan(200);
  const handle = page.getByRole("separator", { name: "Resize sidebar" });
  await handle.focus();
  for (let step = 0; step < 3; step += 1) await page.keyboard.press("ArrowRight");
  const wider = { column: narrow.column + 48, page: narrow.page + 48 };
  await expect.poll(edge).toEqual(wider);
  await page.reload();
  await arrive(page);
  await expect.poll(edge).toEqual(wider);

  await main(page).getByRole("link", { name: /^Oven watch/ }).click();
  await expect(main(page).getByRole("heading", { name: "Oven watch" })).toBeVisible(SLOW);
  await page.getByRole("button", { name: "Hide the sidebar" }).press("Enter");
  await expect(list(page)).toBeHidden();
  // The pressed button went with the sidebar. The keyboard is on the one that brings it back, and so the other way round.
  await expect(page.getByRole("button", { name: "Show the sidebar" })).toBeFocused();
  await expect.poll(async () => (await edge()).column).toBe(0);
  // Search is there once, and what stands in the bar on top can still be pressed beside it.
  await expect(searchButtons(page)).toHaveCount(1);
  await searchButtons(page).click();
  await expect(field(page)).toBeFocused();
  await page.keyboard.press("Escape");
  await page.getByRole("navigation", { name: "breadcrumb" }).getByRole("link", { name: "Agents" }).click();
  await expect(page).toHaveURL(/\/agents\/all$/);
  // This page has no list of its own beside it, so it gets all of the room.
  await expect.poll(async () => (await edge()).page).toBeLessThan(40);

  await page.getByRole("button", { name: "Show the sidebar" }).press("Enter");
  await expect(row(page, "Agents")).toBeVisible();
  await expect(page.getByRole("button", { name: "Hide the sidebar" })).toBeFocused();
  await expect(searchButtons(page)).toHaveCount(1);
});

/** Whether the last words of a line can be read, once the keyboard stands on this button beside it: nothing cuts or covers them. */
async function endIsRead(line: Locator, button: string) {
  await line.getByRole("button", { name: button }).focus();
  return line.locator("span").evaluate((text) => {
    const words = text.lastChild as Text;
    const end = document.createRange();
    end.setStart(words, words.length - 1);
    end.setEnd(words, words.length);
    const { left, top, width, height } = [...end.getClientRects()].at(-1)!;
    return [0.2, 0.5, 0.8].every((part) => text.contains(document.elementFromPoint(left + width / 2, top + height * part)));
  });
}
const supplies = (which: string) => `Can you tell me which of these supplies we should order first for the new kitchen downstairs, the ${which}?`;

test("questions that weren't sent can be told apart, and outlive a reload and a sign-out", async ({ float }) => {
  await mainAgentForTheMember(float);
  const page = await float.member.open("/projects");
  await arrive(page);
  const ask = search(page).locator(".fl-ask");
  const unsent = search(page).getByRole("alert");
  const about = (which: string) => unsent.filter({ hasText: `to Pia: “${supplies(which)}”` });
  const allow = await refuseMessages(page);
  await page.keyboard.press("Control+k");
  for (const which of ["lemons", "oranges"]) {
    await field(page).fill(supplies(which));
    await ask.click();
    await expect(unsent.filter({ hasText: "The message wasn’t sent" })).toBeVisible();
  }
  const bothAreThere = async () => {
    await expect(unsent).toHaveCount(2);
    for (const which of ["lemons", "oranges"]) {
      await expect(about(which)).toContainText("Not sent to Pia");
      expect(await endIsRead(about(which), "Send again"), which).toBe(true);
    }
  };
  await field(page).fill("");
  await bothAreThere();
  await page.reload();
  await arrive(page);
  await page.keyboard.press("Control+k");
  await bothAreThere();

  // Another tab of the same person has them, too. What is discarded there is gone here.
  const tab = await page.context().newPage();
  await tab.goto(float.url("/projects"));
  await arrive(tab);
  await tab.keyboard.press("Control+k");
  await search(tab).getByRole("alert").filter({ hasText: "lemons" }).getByRole("button", { name: "Discard" }).click();
  await expect(search(tab).getByRole("alert")).toHaveCount(1);
  await tab.close();
  await expect(unsent).toHaveCount(1);
  await expect(about("oranges")).toBeVisible();
  await page.keyboard.press("Escape");
  await allow();

  // Somebody else who signs in here sees none of it. It waits for the one who wrote it.
  const signIn = async (who: { email: string; password: string }) => {
    await page.getByLabel("Email").fill(who.email);
    await page.getByLabel("Password").fill(who.password);
    await page.getByRole("button", { name: "Sign In", exact: true }).click();
    await expect(page).not.toHaveURL(/\/auth/, SLOW);
    await page.goto(float.url("/projects"));
    await arrive(page);
  };
  const signOut = async () => {
    await sidebar(page).getByRole("button", { name: "Open account menu" }).click();
    await page.getByRole("dialog", { name: "Account" }).getByRole("button", { name: "Sign out" }).click();
    await expect(page).toHaveURL(/\/auth/, SLOW);
  };
  await signOut();
  await signIn(float.owner);
  await page.keyboard.press("Control+k");
  await expect(field(page)).toBeFocused();
  await expect(unsent).toHaveCount(0);
  await page.keyboard.press("Escape");
  await signOut();
  await signIn(float.member);
  await page.keyboard.press("Control+k");
  await expect(about("oranges")).toBeVisible();

  // The page goes away while a question is on its way, and the server has taken it: nobody knows here. Sent again, it's there once.
  let arrived = () => {};
  const taken = new Promise<void>((resolve) => { arrived = resolve; });
  const comments = (url: URL) => /\/api\/issues\/[^/]+\/comments$/.test(url.pathname);
  await page.route(comments, async (route) => {
    if (route.request().method() !== "POST") return route.fallback();
    await route.fetch();
    arrived();
  });
  await about("oranges").getByRole("button", { name: "Send again" }).click();
  await taken;
  await page.reload();
  await page.unroute(comments);
  await arrive(page);
  await page.keyboard.press("Control+k");
  await expect(about("oranges")).toContainText("Perhaps not sent to Pia");
  await about("oranges").getByRole("button", { name: "Send again" }).click();
  await expect(page).toHaveURL(/\/chats\/pia/, SLOW);
  await expect(unsent).toHaveCount(0);
  await page.reload();
  await expect(main(page).getByText(supplies("oranges"), { exact: true })).toHaveCount(1, SLOW);
  await expect(main(page).getByText(supplies("lemons"))).toHaveCount(0);
  await page.keyboard.press("Control+k");
  await expect(field(page)).toBeFocused();
  await expect(unsent).toHaveCount(0);
});

test("what one sends or discards in another tab is settled, also when this one's answer comes late", async ({ float }) => {
  await mainAgentForTheMember(float);
  const page = await float.member.open("/projects");
  await arrive(page);
  const tab = await page.context().newPage();
  await tab.goto(float.url("/projects"));
  await arrive(tab);
  const ask = search(page).locator(".fl-ask");
  const unsent = (where: Page) => search(where).getByRole("alert");
  const comments = (url: URL) => /\/api\/issues\/[^/]+\/comments$/.test(url.pathname);
  /** The first tab's next message goes off, to the server or to nobody, and its answer waits until it is let go. */
  const holdAnswer = async (reaches: "the server" | "nobody") => {
    let arrived = () => {};
    let letGo = () => {};
    const onItsWay = new Promise<void>((resolve) => { arrived = resolve; });
    const release = new Promise<void>((resolve) => { letGo = resolve; });
    await page.route(comments, async (route) => {
      if (route.request().method() !== "POST") return route.fallback();
      if (reaches === "the server") await route.fetch();
      arrived();
      await release;
      if (reaches === "the server") await route.abort("connectionreset");
      else await route.fulfill({ status: 403, json: { error: "Not allowed" } });
    });
    return {
      onItsWay,
      answer: async () => {
        const isComment = (request: Request) => request.method() === "POST" && comments(new URL(request.url()));
        const over = reaches === "the server" ? page.waitForEvent("requestfailed", isComment) : page.waitForEvent("requestfinished", isComment);
        letGo();
        await over;
        await page.unroute(comments);
      },
    };
  };

  // Discarded in the other tab while it's on its way. The late refusal doesn't bring it back.
  await page.keyboard.press("Control+k");
  await field(page).fill("Is the oven off");
  let held = await holdAnswer("nobody");
  await ask.click();
  await held.onItsWay;
  await tab.keyboard.press("Control+k");
  await unsent(tab).filter({ hasText: "Is the oven off" }).getByRole("button", { name: "Discard" }).click();
  await expect(unsent(tab)).toHaveCount(0);
  await held.answer();
  for (const where of [page, tab]) {
    await where.reload();
    await arrive(where);
    await where.keyboard.press("Control+k");
    await expect(field(where)).toBeFocused();
    await expect(unsent(where)).toHaveCount(0);
  }

  // Sent in the other tab, while the first one's answer gets lost: the first tab is done with it, too.
  await field(page).fill("Is the cellar locked");
  held = await holdAnswer("the server");
  await ask.click();
  await held.onItsWay;
  await unsent(tab).filter({ hasText: "Perhaps not sent to Pia: “Is the cellar locked”" }).getByRole("button", { name: "Send again" }).click();
  await expect(tab).toHaveURL(/\/chats\/pia/, SLOW);
  await held.answer();
  await expect(search(page)).toHaveCount(0);
  await page.keyboard.press("Control+k");
  await expect(field(page)).toBeFocused();
  await expect(unsent(page)).toHaveCount(0);
  await tab.reload();
  await expect(main(tab).getByText("Is the cellar locked", { exact: true })).toHaveCount(1, SLOW);
});

test("Search on a tablet, and with a browser set to large letters", async ({ float, playwright }, info) => {
  await float.owner.ok("POST", `/api/companies/${float.company.id}/issues`, { title: "Order rye flour" });
  await mainAgentForTheMember(float);
  const watch = await agent(float, "Oven watch");
  const signedIn = await (await float.member.open("/issues")).context().storageState();
  // Under a finger every button of the frame's own is 44 px high and wide.
  const start = (...args: string[]) => playwright.chromium.launch({ args, ...(info.project.use.channel ? { channel: info.project.use.channel } : {}) });
  const tablet = await start();
  const large = await start("--blink-settings=minimumFontSize=32");
  // The letters somebody chose as the usual size: what is measured in them grows, the window doesn't.
  const usual = await start("--blink-settings=defaultFontSize=32");
  try {
    for (const browser of [tablet, large, usual]) {
      const page = await browser.newPage({
        ...(browser === tablet ? { viewport: { width: 1024, height: 768 }, hasTouch: true, isMobile: true } : { viewport: { width: 768, height: 900 } }),
        storageState: signedIn, baseURL: info.project.use.baseURL,
      });
      await page.goto(float.url("/projects"));
      await expect(searchButtons(page)).toBeVisible(SLOW);
      const narrow = () => page.locator(".fl-head .fl-icon, .fl-head .fl-find, .fl-show button, .fl-search button, .fl-search [role=option]").evaluateAll((all) => all
        .map((each) => [each.getAttribute("aria-label") ?? each.textContent, each.getBoundingClientRect()] as const)
        .filter(([, box]) => box.width > 0 && (box.width < 43.5 || box.height < 43.5)).map(([name, box]) => `${name}: ${box.width} x ${box.height}`));
      // A line is lower than its letters, or a row lower than its line.
      const cut = () => page.locator(".fl-search input, .fl-search .fl-hit-name, .fl-search small").evaluateAll((all) => all.filter((each) => {
        const style = getComputedStyle(each);
        const line = Number.parseFloat(style.lineHeight);
        const row = (each.closest("[role=option], button") ?? each).getBoundingClientRect();
        return line < Number.parseFloat(style.fontSize) * 1.2 || row.height < line - 0.5 || (each.tagName !== "SMALL" && each.getBoundingClientRect().width < 44);
      }).map((each) => each.textContent || "the field"));
      await page.keyboard.press("Control+k");
      await expect(field(page)).toBeFocused();
      await page.keyboard.type("rye");
      await expect(search(page).getByRole("option", { name: /Order rye flour/ })).toBeVisible();
      if (browser === large) expect(await field(page).evaluate((input) => getComputedStyle(input).fontSize)).toBe("32px");
      expect(await cut()).toEqual([]);
      // The last row says whole what it would look for.
      const everywhere = search(page).getByRole("option", { name: "Search everywhere for “rye”" }).locator("span").last();
      expect(await everywhere.evaluate((text) => text.scrollHeight - text.clientHeight + text.scrollWidth - text.clientWidth)).toBeLessThanOrEqual(1);
      if (browser === tablet) expect(await narrow()).toEqual([]);
      // Three questions that weren't sent leave the field and the find that Return opens in sight, and the newest can be read.
      const allow = await refuseMessages(page);
      for (const question of ["Who has the keys to the cellar tonight", "Is there salt", "Where is the sieve"]) {
        await field(page).fill(question);
        await search(page).locator(".fl-ask").click();
        await expect(search(page).getByText("Press the row again to retry")).toBeVisible();
      }
      await field(page).fill("rye");
      const find = search(page).getByRole("option", { name: /Order rye flour/ });
      await expect(find).toHaveAttribute("data-selected", "true");
      await expect(search(page).getByRole("alert")).toHaveCount(3);
      const newest = search(page).getByRole("alert").first();
      await expect(newest).toContainText("Where is the sieve");
      for (const part of [field(page), find, search(page).locator(".fl-ask"), newest.locator("span")]) {
        expect(await part.evaluate((each) => {
          const { left, top, width, height } = each.getBoundingClientRect();
          return [3, height / 2, height - 3].every((y) => each.contains(document.elementFromPoint(left + width / 2, top + y)));
        }), String(part)).toBe(true);
      }
      if (browser === tablet) expect(await narrow()).toEqual([]);
      // The end of a long one can be read beside each of its buttons.
      await field(page).fill(supplies("lemons"));
      await search(page).locator(".fl-ask").click();
      await expect(search(page).getByText("Press the row again to retry")).toBeVisible();
      await field(page).fill("rye");
      const long = search(page).getByRole("alert").filter({ hasText: "lemons" });
      for (const button of ["Send again", "Discard"]) expect(await endIsRead(long, button), button).toBe(true);
      await allow();
      await page.keyboard.press("Escape");
      await page.getByRole("button", { name: "Hide the sidebar" }).click();
      await expect(page.getByRole("button", { name: "Show the sidebar" })).toBeVisible();
      if (browser === tablet) expect(await narrow()).toEqual([]);
      if (browser !== usual) continue;
      // The hidden sidebar is gone for the keyboard and the ear, too, and the bar on top can be pressed beside the buttons.
      expect(await page.evaluate(() => getComputedStyle(document.documentElement).fontSize)).toBe("32px");
      await expect(searchButtons(page)).toHaveCount(1);
      await expect(page.getByRole("button", { name: /organization switcher$/ })).toHaveCount(0);
      await page.goto(float.url(`/agents/${watch.id}`));
      await expect(main(page).getByRole("heading", { name: "Oven watch" })).toBeVisible(SLOW);
      await page.getByRole("button", { name: "Hide the sidebar" }).click();
      await page.getByRole("navigation", { name: "breadcrumb" }).getByRole("link", { name: "Agents" }).click({ timeout: 5_000 });
      await expect(page).toHaveURL(/\/agents\/all$/);
    }
  } finally {
    await usual.close();
    await large.close();
    await tablet.close();
  }
});

test("the organization's menu and the person's own", async ({ float }) => {
  const { admin, member, company } = float;
  const second = await admin.ok<{ id: string; name: string; issuePrefix: string }>("POST", "/api/companies", { name: `${company.name} Two` });
  const orgMenu = (page: Page, name: string) => sidebar(page).getByRole("button", { name: `Open ${name} organization switcher` });
  const orgs = (page: Page) => page.getByRole("menu").getByRole("menuitemradio");

  // Somebody with one organization sees that one, and with two changes from one to the other.
  let page = await member.open("/issues");
  await arrive(page);
  await expect(orgMenu(page, company.name).locator(".lucide-chevrons-up-down")).toBeVisible();
  await orgMenu(page, company.name).click();
  await expect(orgs(page)).toHaveCount(1);
  await expect(orgs(page)).toContainText(company.name);
  await page.keyboard.press("Escape");
  await expect(orgs(page)).toHaveCount(0);
  // The next visit doesn't wait for the server's list: until it arrives, the menu holds what this browser knew.
  let letItArrive = () => {};
  const held = new Promise<void>((resolve) => { letItArrive = resolve; });
  await page.route((url) => url.pathname === "/api/companies", async (route) => { await held; await route.continue(); });
  await page.reload();
  await arrive(page);
  await orgMenu(page, company.name).click();
  await expect(orgs(page)).toContainText([company.name]);
  const answer = page.waitForResponse((response) => new URL(response.url()).pathname === "/api/companies");
  letItArrive();
  expect((await answer).status()).toBe(200);
  await expect(orgs(page)).toContainText([company.name]);
  await page.keyboard.press("Escape");
  await expect(orgs(page)).toHaveCount(0);

  const other = await admin.open("/issues");
  await arrive(other);
  await orgMenu(other, company.name).click();
  // The tick is there for the ear, too: one is chosen, and it's this one.
  await expect(orgs(other).and(other.getByRole("menuitemradio", { checked: true }))).toHaveText(new RegExp(`${company.name}${company.issuePrefix}$`));
  await orgs(other).filter({ hasText: second.name }).click();
  await expect(other).toHaveURL(new RegExp(`/${second.issuePrefix}(/|$)`));
  await other.reload();
  await arrive(other);
    await expect(orgMenu(other, second.name)).toBeVisible();

  // The person's own menu: light and dark stay after a reload, Settings opens, and Sign out closes the app.
  const account = async () => {
    await sidebar(page).getByRole("button", { name: "Open account menu" }).click();
    const menu = page.getByRole("dialog", { name: "Account" });
    await expect(menu).toContainText(member.name);
    return menu;
  };
  const dark = () => page.evaluate(() => document.documentElement.classList.contains("dark"));
  const before = await dark();
  await (await account()).getByRole("button", { name: "Appearance" }).click();
  await page.getByRole("menuitemradio", { name: before ? "Light" : "Dark" }).click();
  await expect.poll(dark).toBe(!before);
  await page.reload();
  await arrive(page);
  expect(await dark()).toBe(!before);
  await (await account()).getByRole("link", { name: "Settings" }).click();
  await expect(page).toHaveURL(/settings/);
  await expect(main(page)).toBeVisible(SLOW);
  await expect(searchButtons(page)).toHaveCount(1);
  page = await member.open("/issues");
  await arrive(page);
  await (await account()).getByRole("button", { name: "Sign out" }).click();
  await expect(page).toHaveURL(/\/auth/, SLOW);
  await page.goto(float.url("/issues"));
  await expect(page).toHaveURL(/\/auth/, SLOW);
  await expect(list(page)).toHaveCount(0);
});
