import { randomUUID } from "node:crypto";
import type { Browser, Locator, Page } from "@playwright/test";
import { expect, test, type Float, type Person } from "./float.shared";
import { goTo, openProject, openTask, sendNewTask } from "./float.ways";

// Float on a phone: one bar with up to five places of the person's own choice, a round button for everything else, and one
// button on top that says where one is. A phone uses them with a finger. On a computer the same frame stands in a window
// as narrow as a phone and is used with a mouse, and in a wide window the sidebar is there instead.

const START = ["Smarty", "Inbox", "Projects", "Tasks", "Search"];
const LOAD = { timeout: 45_000 };
const finger = () => test.info().project.name === "phone";
const press = (target: Locator) => (finger() ? target.tap() : target.click());
/** The same at a place on the screen, whatever is there. */
const pressAt = (page: Page, { x, y }: { x: number; y: number }) => (finger() ? page.touchscreen.tap(x, y) : page.mouse.click(x, y));

const bar = (page: Page) => page.getByRole("navigation", { name: "Mobile navigation" });
const places = (page: Page) => bar(page).locator(".fl-place-name");
const place = (page: Page, name: string) => bar(page).getByRole("link", { name: new RegExp(`^${name}`) });
const here = (page: Page) => bar(page).locator('[aria-current="page"]');
const round = (page: Page) => bar(page).getByRole("button", { name: /^(More|Close|Done)/ });
const more = (page: Page) => page.getByRole("dialog", { name: "More", exact: true });
const change = (page: Page) => page.getByRole("dialog", { name: "Change your bar" });
const top = (page: Page) => page.locator(".fl-where");
const behindTop = (page: Page) => page.locator("[data-mobile-drawer]");
const down = (page: Page) => page.evaluate(() => Math.round(window.scrollY));

/** Opens an address where the phone's frame is: on a phone at once, on a computer in a window made narrow. */
async function openNarrow(person: Person, path: string) {
  const page = await person.open(path);
  if (!finger()) {
    await expect(page.getByRole("navigation", { name: "Workspace navigation" })).toBeVisible(LOAD);
    await expect(bar(page)).toHaveCount(0);
    await page.setViewportSize({ width: 390, height: 844 });
  }
  await expect(places(page).first()).toBeVisible(LOAD);
  return page;
}

/** One finger, or the mouse with its button held, from one point to another. The browser gets every step of the way. */
async function drag(page: Page, from: { x: number; y: number }, to: { x: number; y: number }) {
  const steps = 12;
  const at = (step: number) => ({ x: from.x + ((to.x - from.x) * step) / steps, y: from.y + ((to.y - from.y) * step) / steps });
  const frame = () => page.evaluate(() => new Promise((resolve) => requestAnimationFrame(resolve)));
  if (!finger()) {
    await page.mouse.move(from.x, from.y);
    await page.mouse.down();
    for (let step = 1; step <= steps; step++) { await page.mouse.move(at(step).x, at(step).y); await frame(); }
    return page.mouse.up();
  }
  const browser = await page.context().newCDPSession(page);
  const touch = (type: "touchStart" | "touchMove" | "touchEnd", touchPoints: { x: number; y: number }[]) => browser.send("Input.dispatchTouchEvent", { type, touchPoints });
  await touch("touchStart", [from]);
  for (let step = 1; step <= steps; step++) { await touch("touchMove", [at(step)]); await frame(); }
  // The finger rests before it lifts. After a flick Chrome takes the next tap for the end of the momentum, not for a press.
  for (let still = 1; still <= 4; still++) { await touch("touchMove", [{ x: to.x, y: to.y + (still % 2) }]); await frame(); }
  await touch("touchEnd", []);
  await browser.detach();
}
/** The middle of something that has stopped moving. */
async function middle(target: Locator) {
  await target.click({ trial: true });
  const box = (await target.boundingBox())!;
  return { x: box.x + box.width / 2, y: box.y + box.height / 2 };
}
/** From one thing to another in a list that scrolls: looking at the second can move the first, so both are taken as they stand together. */
async function dragTo(page: Page, from: Locator, to: Locator) {
  let [one, two] = [await middle(from), await middle(to)];
  for (let again = await middle(from); again.y !== one.y; again = await middle(from)) [one, two] = [again, await middle(to)];
  await drag(page, one, two);
}
/** Moves what one reads: a swipe on a phone, the wheel on a computer. `by` above 0 goes further down. */
async function scroll(page: Page, by: number) {
  if (finger()) return drag(page, { x: 195, y: 420 + by / 2 }, { x: 195, y: 420 - by / 2 });
  await page.mouse.move(195, 420);
  await page.mouse.wheel(0, by);
}

/** Reads back in a chat, as far as it takes: one that has just opened still holds on to its latest message for a moment. */
const readBack = (page: Page) => expect.poll(async () => {
  await scroll(page, -400);
  return page.locator("#main-content").getAttribute("data-mobile-nav");
}).toBe("hidden");

/** A question on a task that waits for its owner. */
const ask = ({ owner }: Float, task: { id: string }) => owner.ok("POST", `/api/issues/${task.id}/interactions`, {
  kind: "ask_user_questions", continuationPolicy: "none",
  payload: { version: 1, questions: [{ id: "color", prompt: "Which color?", selectionMode: "single", options: [{ id: "red", label: "Red" }, { id: "blue", label: "Blue" }] }] },
});

/** The first agent a person makes is their own Smarty. It never runs: these journeys are about the way there, not about answers. */
const smartyOf = ({ company }: Float, person: Person) => person.ok<{ id: string; name: string }>("POST", `/api/companies/${company.id}/agents`, {
  name: `${person.name.split(" ")[0]}'s Smarty`, adapterType: "process", adapterConfig: { command: process.execPath, args: ["--version"] },
  runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
});
const newTask = ({ company, owner }: Float, title: string) => owner.ok<{ id: string; identifier: string }>("POST", `/api/companies/${company.id}/issues`, { title, status: "todo" });
const newProject = ({ company, owner }: Float, name: string) => owner.ok<{ id: string }>("POST", `/api/companies/${company.id}/projects`, { name });

type Pins = { pinnedNavigation: string[] | null };
const listOf = async ({ company }: Float, person: Person) => (await person.ok<Pins>("GET", `/api/companies/${company.id}/sidebar-preferences/me`)).pinnedNavigation ?? [];
const saveList = async (float: Float, person: Person, pinnedNavigation: string[]) => {
  const address = `/api/companies/${float.company.id}/sidebar-preferences/me`;
  const { pinnedNavigation: expectedPinnedNavigation } = await person.ok<Pins>("GET", address);
  return person.ok("PUT", address, { expectedUserId: person.id, pinnedNavigation, expectedPinnedNavigation });
};
/** What the server keeps of a person's bar. Asked until it is there, so that a reload afterwards shows what was saved. */
const expectSaved = (float: Float, person: Person, entry: string | undefined) =>
  expect.poll(async () => (await listOf(float, person)).find((pin) => pin.startsWith("phone-bar:"))).toBe(entry);

test("a person gets everywhere from the bar and the panel behind its round button", async ({ float }) => {
  const smarty = await smartyOf(float, float.owner);
  const task = await newTask(float, "Order new cards");
  await ask(float, task);
  const page = await openNarrow(float.owner, "/issues");
  await expect(places(page)).toHaveText(START);
  await expect(place(page, "Inbox")).toHaveAccessibleName("Inbox, 1 wait for you");
  await expect(place(page, "Inbox").locator(".fl-badge")).toHaveText("1");

  for (const [name, address] of [["Inbox", /\/decisions/], ["Projects", /\/projects$/], ["Tasks", /\/issues(\?|$)/], ["Smarty", new RegExp(`/chats/`)]] as const) {
    await press(place(page, name));
    await expect(page).toHaveURL(address);
    await expect(here(page)).toHaveCount(1);
    await expect(here(page)).toContainText(name);
  }
  await expect(top(page)).toContainText(smarty.name);

  // Search opens where the bar was, ready to type.
  await press(bar(page).getByRole("button", { name: "Search" }));
  const search = page.getByRole("dialog", { name: "Search" });
  await expect(search.getByRole("combobox")).toBeFocused();
  await press(search.getByRole("button", { name: "Close", exact: true }));
  await expect(search).toHaveCount(0);
  await press(bar(page).getByRole("button", { name: "Search" }));
  await expect(search.getByRole("combobox")).toBeFocused();
  await page.keyboard.type("order new");
  await press(search.getByRole("option", { name: /Order new cards/ }));
  await expect(page).toHaveURL(new RegExp(`/issues/${task.identifier}`));
  await expect(search).toHaveCount(0);

  // Everything else is behind the round button.
  await press(round(page));
  await expect(more(page).locator(".fl-tiles .fl-place-name")).toHaveText(["Agents", "Routines", "Dashboard", "New task", "Settings"]);
  await press(more(page).getByRole("link", { name: "Agents" }));
  await expect(page).toHaveURL(/\/agents/);
  await expect(more(page)).toBeHidden();
  if (finger()) {
    // A swipe up on the bar opens it, and one down closes it. Nothing under the finger is pressed.
    const from = await middle(place(page, "Projects"));
    await drag(page, from, { x: from.x + 4, y: from.y - 120 });
    await expect(more(page)).toBeVisible();
    const grip = (await more(page).boundingBox())!;
    await drag(page, { x: 195, y: grip.y + 30 }, { x: 195, y: grip.y + 190 });
  } else {
    await press(round(page));
    await expect(more(page)).toBeVisible();
    await page.keyboard.press("Escape");
  }
  await expect(more(page)).toBeHidden();
  await expect(page).toHaveURL(/\/agents/);
  await press(round(page));
  await press(more(page).getByRole("link", { name: "Settings" }));
  await expect(page).toHaveURL(/\/settings/);
  await press(round(page));
  await press(more(page).getByRole("button", { name: "New task" }));
  const write = page.getByRole("dialog", { name: "New task" });
  await write.getByRole("textbox").first().fill("Order rye flour");
  await sendNewTask(page);
  await expect(write).toHaveCount(0);

  // It is there for good, and once opened it stands in the window behind the button on top, as the only marked row.
  await page.reload();
  await expect(places(page)).toHaveText(START, LOAD);
  await openTask(page, "Order rye flour");
  await expect(page.getByRole("main").getByText("Order rye flour").filter({ visible: true }).first()).toBeVisible(LOAD);
  await press(top(page));
  const recent = behindTop(page).getByRole("region", { name: "Recents" }).getByRole("link", { name: /Order rye flour$/ });
  await expect(recent).toHaveAttribute("aria-current", "page");
  await expect(behindTop(page).locator('[aria-current="page"]')).toHaveCount(1);
});

test("the name of each page stands clear of the button on top", async ({ float }) => {
  await smartyOf(float, float.owner);
  await newProject(float, "Website refresh");
  await newTask(float, "Order new cards");
  const page = await openNarrow(float.owner, "/issues");
  for (const name of ["Inbox", "Projects", "Tasks", "Agents", "Routines", "Dashboard"] as const) {
    await goTo(page, name);
    // Where it stands and how often: a page may have it a second time for a screen reader only, one pixel wide.
    const titles = () => page.locator(".app-content-column").getByRole("heading", { name, exact: true, level: 1 })
      .evaluateAll((all) => all.map((each) => each.getBoundingClientRect()).filter((box) => box.width > 1).map((box) => box.y));
    await expect.poll(async () => (await titles()).length, LOAD).toBe(1);
    const under = await top(page).evaluate((button) => button.getBoundingClientRect().bottom);
    await expect.poll(async () => (await titles())[0]).toBeGreaterThanOrEqual(under);
    // What is closed is no window: whoever gives the keyboard back after a window of their own looks for the open one.
    await expect(page.locator('[role="dialog"]')).toHaveCount(0);
  }
});

test("a person changes their bar and finds it again after a reload, on a narrower phone and in another browser", async ({ float }) => {
  const { company, owner, member } = float;
  await smartyOf(float, owner);
  await smartyOf(float, member);
  const project = await newProject(float, "Website refresh");
  await Promise.all(Array.from({ length: 24 }, (_, index) => newTask(float, `Bake tray ${index + 1}`)));
  await saveList(float, owner, ["new-task", "/issues", "/decisions", `project:${company.id}:${project.id}`]);
  const page = await openNarrow(owner, "/issues");
  await expect(page.getByRole("main").getByText("Bake tray 1", { exact: true })).toBeVisible(LOAD);
  await scroll(page, 200);
  await expect.poll(() => down(page)).toBeGreaterThan(50);

  await press(round(page));
  await press(more(page).getByRole("button", { name: "Change your bar" }));
  await expect(bar(page).getByRole("button", { name: "Smarty always stays" })).toBeDisabled();

  // Drag to move. The page behind stays where it is, and nothing gets in front of the own Smarty.
  const before = await down(page);
  const spot = (name: string) => bar(page).getByRole("button", { name: `Take ${name} off the bar` });
  await drag(page, await middle(spot("Inbox")), await middle(spot("Tasks")));
  await expect(places(page)).toHaveText(["Smarty", "Projects", "Tasks", "Inbox", "Search"]);
  const last = await middle(spot("Search"));
  await drag(page, last, { x: (await bar(page).boundingBox())!.x, y: last.y });
  await expect(places(page)).toHaveText(["Smarty", "Search", "Projects", "Tasks", "Inbox"]);
  expect(await down(page)).toBe(before);

  // Tap to take one off, tap to put one on, also something pinned. On a full bar a new one takes the last place.
  await press(spot("Search"));
  await expect(places(page)).toHaveText(["Smarty", "Projects", "Tasks", "Inbox"]);
  await expect(change(page).getByRole("button", { name: "Put Search on the bar" })).toBeVisible();
  await press(change(page).getByRole("button", { name: "Put Routines on the bar" }));
  await expect(places(page)).toHaveText(["Smarty", "Projects", "Tasks", "Inbox", "Routines"]);
  await press(change(page).getByRole("button", { name: "Put Website refresh on the bar" }));
  const mine = ["Smarty", "Projects", "Tasks", "Inbox", "Website refresh"];
  await expect(places(page)).toHaveText(mine);
  await press(round(page));
  await press(round(page));
  await expect(more(page)).toBeHidden();

  await expectSaved(float, owner, `phone-bar:/projects /issues /decisions project::${project.id}`);
  await page.reload();
  await expect(places(page)).toHaveText(mine, LOAD);
  await press(place(page, "Website refresh"));
  await expect(page).toHaveURL(/\/projects\/website-refresh/);
  await expect(here(page)).toHaveText("Website refresh");

  // The panel stays open while the page behind it still finds its address: a project ends at the one of its tasks.
  await press(place(page, "Tasks"));
  await expect(page).toHaveURL(/\/issues(\?|$)/);
  let letItArrive = () => {};
  const held = new Promise<void>((resolve) => { letItArrive = resolve; });
  const aProject = (url: URL) => url.pathname.startsWith("/api/projects/");
  await page.route(aProject, async (route) => { await held; await route.continue(); });
  await page.reload();
  await expect(places(page)).toHaveText(mine, LOAD);
  await press(place(page, "Website refresh"));
  await expect(page).toHaveURL(/\/projects\/website-refresh/);
  await press(round(page));
  await expect(more(page)).toBeVisible();
  letItArrive();
  await expect(page.locator("#main-content").getByText("Website refresh", { exact: true }).first()).toBeVisible(LOAD);
  await expect(more(page)).toBeVisible();
  await page.unroute(aProject);
  await press(round(page));
  await expect(more(page)).toBeHidden();

  // Four fit a phone 320 wide. The fifth waits in the panel and comes back when there is room.
  await page.setViewportSize({ width: 320, height: 568 });
  await expect(places(page)).toHaveText(mine.slice(0, 4));
  for (const one of await bar(page).locator("a").all()) expect((await one.boundingBox())!.width).toBeGreaterThanOrEqual(50);
  await press(round(page));
  await expect(more(page).getByRole("link", { name: "Website refresh" })).toBeVisible();
  await page.setViewportSize({ width: 390, height: 844 });
  await expect(places(page)).toHaveText(mine);

  // It is the person's, not the browser's: the same bar after signing in elsewhere, and the colleague's is as it was.
  const other = await float.visitor();
  await other.setViewportSize({ width: 390, height: 844 });
  await other.goto("/auth");
  await other.getByLabel("Email").fill(owner.email);
  await other.getByLabel("Password").fill(owner.password);
  await press(other.getByRole("button", { name: "Sign In", exact: true }));
  await expect(other).not.toHaveURL(/\/auth/, LOAD);
  await other.goto(float.url("/issues"));
  await expect(places(other)).toHaveText(mine, LOAD);
  const colleague = await openNarrow(member, "/issues");
  await expect(places(colleague)).toHaveText(START);
  await expectSaved(float, member, undefined);

  if (!finger()) {
    // In a wide window the sidebar shows the pin, and no trace of what the bar keeps in the same list. Unpinned there, it
    // leaves the bar, and the rest of the bar stays.
    await page.setViewportSize({ width: 1440, height: 900 });
    const sidebar = page.getByRole("navigation", { name: "Workspace navigation" });
    const pinned = sidebar.getByText("Website refresh", { exact: true });
    await expect(pinned).toBeVisible();
    await expect(sidebar).not.toContainText("phone-bar");
    await expect(bar(page)).toHaveCount(0);
    await pinned.hover();
    const unpin = sidebar.getByRole("button", { name: "Unpin Website refresh" });
    await unpin.click();
    await expect(unpin).toHaveCount(0);
    await page.setViewportSize({ width: 390, height: 844 });
    await expect(places(page)).toHaveText(mine.slice(0, 4));
  }
});

test("a reader without a Smarty and without pins has a bar of their own too, and is told when they may not make a task", async ({ float }) => {
  const { company, owner, reader } = float;
  const page = await openNarrow(reader, "/issues");
  await expect(places(page)).toHaveText(START.slice(1));
  await press(round(page));
  await expect(more(page).getByRole("heading", { name: "Pinned" })).toHaveCount(0);
  await press(more(page).getByRole("button", { name: "Change your bar" }));
  await press(change(page).getByRole("button", { name: "Put Agents on the bar" }));
  const mine = ["Inbox", "Projects", "Tasks", "Search", "Agents"];
  await expect(places(page)).toHaveText(mine);
  await expectSaved(float, reader, "phone-bar:/decisions /projects /issues search /agents/all");
  await page.reload();
  await expect(places(page)).toHaveText(mine, LOAD);

  // The server decides who may make a task. What was written stays, with the reason beside it.
  await press(round(page));
  await press(more(page).getByRole("button", { name: "New task" }));
  const write = page.getByRole("dialog", { name: "New task" });
  await write.getByRole("textbox").first().fill("Not mine to make");
  await sendNewTask(page);
  await expect(write.getByRole("alert")).toContainText("Viewer access is read-only");
  await expect(write.getByRole("textbox").first()).toHaveText("Not mine to make");
  expect(await reader.status("POST", `/api/companies/${company.id}/issues`, { title: "Not mine to make" })).toBe(403);
  expect(await owner.ok("GET", `/api/companies/${company.id}/issues`)).toEqual([]);
});

test("a member starts a task on the page of an agent and of a project", async ({ float }) => {
  const { company, owner, member } = float;
  // The first agent becomes its maker's own, and nobody else may give that one work.
  await smartyOf(float, owner);
  const oven = await owner.ok<{ id: string }>("POST", `/api/companies/${company.id}/agents`, { name: "Oven watch", adapterType: "process", adapterConfig: { command: process.execPath, args: ["--version"] }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } } });
  const winter = await newProject(float, "Winter menu");
  const page = await openNarrow(member, "/issues");
  const button = page.getByRole("main").getByRole("button", { name: /^New task$/i }).filter({ visible: true }).first();
  const made = async () => (await owner.ok<{ title: string; projectId: string | null }[]>("GET", `/api/companies/${company.id}/issues`)).map(({ title, projectId }) => `${title} ${projectId}`).sort();
  const wanted = ["Order rye flour null", `Order wheat flour ${winter.id}`];
  for (const [index, address] of [`/agents/${oven.id}`, `/projects/${winter.id}`].entries()) {
    await page.goto(float.url(address));
    await press(button);
    const write = page.getByRole("dialog", { name: "New task" });
    await write.getByRole("textbox").first().fill(["Order rye flour", "Order wheat flour"][index]!);
    await sendNewTask(page);
    await expect(write).toBeHidden(LOAD);
    await expect.poll(made, LOAD).toEqual(wanted.slice(0, index + 1));
  }
});

test("a change that the server refuses is said in the panel, and the bar shows what is really saved", async ({ float }) => {
  const { owner } = float;
  await smartyOf(float, owner);
  const page = await openNarrow(owner, "/issues");
  await expect(places(page)).toHaveText(START);
  // The app adds the pages to a new person's list by itself. After that the list is filled up to the most the server takes.
  await expect.poll(async () => (await listOf(float, owner)).some((pin) => pin.startsWith("added:"))).toBe(true);
  const list = await listOf(float, owner);
  await saveList(float, owner, [...list, ...Array.from({ length: 4096 - list.length }, (_, index) => `gone:${index}`)]);
  await page.reload();
  await press(round(page));
  await press(more(page).getByRole("button", { name: "Change your bar" }));
  await press(bar(page).getByRole("button", { name: "Take Search off the bar" }));
  const alert = change(page).getByRole("alert");
  await expect(alert).toContainText("Couldn’t save");
  await expect(places(page)).toHaveText(START);
  /** All of it can be read: nothing lies over it and it is not scrolled away. */
  const canBeRead = () => expect.poll(() => alert.evaluate((one) => {
    const { left, right, top, bottom } = one.getBoundingClientRect();
    return [top + 3, (top + bottom) / 2, bottom - 3].every((y) => one.contains(document.elementFromPoint((left + right) / 2, y)));
  })).toBe(true);
  await canBeRead();
  // Also on the smallest phone, with the list of pins below, wherever in the panel one is.
  await page.setViewportSize({ width: 320, height: 568 });
  await expect(places(page)).toHaveText(START.slice(0, 4));
  await canBeRead();
  await press(bar(page).getByRole("button", { name: "Take Inbox off the bar" }));
  await expect(alert).toContainText("Couldn’t save");
  await expect(places(page)).toHaveText(START.slice(0, 4));
  await canBeRead();
  const last = change(page).getByRole("button", { name: /^Reorder pinned / }).last();
  await last.scrollIntoViewIfNeeded();
  await canBeRead();
  await last.focus();
  // The keyboard's place is not hidden under it either.
  expect(await last.evaluate((one) => { const { left, top, width, height } = one.getBoundingClientRect(); return one.contains(document.elementFromPoint(left + width / 2, top + height / 2)); })).toBe(true);

  // Back in "More" it lies over nothing one can press.
  await press(round(page));
  const again = more(page).getByRole("button", { name: "Change your bar" });
  await again.scrollIntoViewIfNeeded();
  const [words, button] = [(await more(page).getByRole("alert").boundingBox())!, (await again.boundingBox())!];
  expect(button.y + button.height).toBeLessThanOrEqual(words.y + 1);

  // With room in the list the same tap is saved.
  await saveList(float, owner, list);
  await page.setViewportSize({ width: 390, height: 844 });
  await page.reload();
  await press(round(page));
  await press(more(page).getByRole("button", { name: "Change your bar" }));
  await press(bar(page).getByRole("button", { name: "Take Search off the bar" }));
  await expect(places(page)).toHaveText(START.slice(0, 4));
  await expectSaved(float, owner, "phone-bar:/decisions /projects /issues");
  await expect(change(page).getByRole("alert")).toHaveCount(0);
  await page.reload();
  await expect(places(page)).toHaveText(START.slice(0, 4), LOAD);
});

test("the button on top says where one is and opens the Smarties and what one did last", async ({ float }) => {
  const { company, owner, member } = float;
  const [mine, theirs] = [await smartyOf(float, owner), await smartyOf(float, member)];
  await member.ok("POST", `/api/companies/${company.id}/chats/${theirs.id}`, {});
  await newProject(float, "Website refresh");
  const task = await newTask(float, "Order new cards");
  const page = await openNarrow(owner, "/issues");
  await expect(top(page)).toContainText(company.name);
  // A page without a name of its own gets one under that button, and a page that has one does not get another.
  await expect(page.getByRole("heading", { name: "Tasks", exact: true })).toHaveCount(1);

  // From top to bottom: the organization, the Smarties, every chat, the person.
  await press(top(page));
  await expect(behindTop(page)).toBeVisible();
  await settled(page);
  const order = [
    behindTop(page).getByRole("button", { name: `Open ${company.name} organization switcher` }), behindTop(page).getByRole("link", { name: mine.name }),
    behindTop(page).getByText(theirs.name), behindTop(page).getByRole("link", { name: "All chats" }), behindTop(page).getByRole("button", { name: "Open account menu" }),
  ];
  const tops = [];
  for (const part of order) tops.push((await part.boundingBox())!.y);
  expect(tops).toEqual([...tops].sort((a, b) => a - b));
  await expect(order.at(-1)!).toContainText(owner.name);
  // A press beside it closes it, and does nothing on the page.
  await pressAt(page, { x: 370, y: 620 });
  await expect(behindTop(page)).toBeHidden();
  await expect(page).toHaveURL(/\/issues(\?|$)/);
  await press(top(page));
  await expect(behindTop(page)).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(behindTop(page)).toBeHidden();
  await expect(top(page)).toBeFocused();

  // Somebody else's chat names that Smarty on top, and no place on the bar is marked.
  await press(top(page));
  await press(behindTop(page).getByText(theirs.name));
  await expect(top(page)).toContainText(theirs.name);
  await expect(behindTop(page)).toBeHidden();
  await expect(here(page)).toHaveCount(0);

  // A project leads back to where it stands. While a menu is open, a press on the frame only closes the menu.
  await openProject(page, "Website refresh");
  await expect(page).toHaveURL(/\/projects\/website-refresh/);
  await expect(top(page)).toHaveText("Projects");
  await expect(page.getByRole("main").getByRole("heading", { name: "Website refresh", exact: true })).toBeVisible();
  await expect(page.getByRole("heading", { name: "Website refresh", exact: true })).toHaveCount(1);
  for (const under of [top(page), round(page)]) {
    const box = (await under.boundingBox())!;
    await press(page.getByRole("main").locator('button[aria-haspopup="menu"]').filter({ visible: true }).first());
    await expect(page.getByRole("menu")).toBeVisible();
    await settled(page);
    await pressAt(page, { x: box.x + box.width / 2, y: box.y + box.height / 2 });
    await expect(page.getByRole("menu")).toHaveCount(0);
    // Whatever a click still does, it has done once the next frame is drawn.
    await page.evaluate(() => new Promise((resolve) => requestAnimationFrame(() => requestAnimationFrame(resolve))));
    await expect(page).toHaveURL(/\/projects\/website-refresh/);
    await expect(more(page)).toBeHidden();
  }
  await press(top(page));
  await expect(page).toHaveURL(/\/projects$/);

  // The window has the way to every chat and to Settings, and each page there leads back to the list.
  await press(top(page));
  await press(behindTop(page).getByRole("link", { name: "All chats" }));
  await expect(page).toHaveURL(/\/chats$/);
  await press(top(page));
  await press(behindTop(page).getByRole("link", { name: "Settings", exact: true }));
  await expect(page).toHaveURL(/\/company\/settings\/instance\/home$/);
  await expect(behindTop(page)).toBeHidden();
  await page.goto(float.url("/company/settings/instance/profile"));
  await expect(top(page)).toHaveText("Settings", LOAD);
  await press(top(page));
  await expect(page).toHaveURL(/\/company\/settings\/instance\/home$/);
  // What only the server's administrator has stands behind one more door, and leads back to it.
  await openNarrow(float.admin, "/issues");
  const server = await float.admin.open("/company/settings/instance/experimental");
  await expect(top(server)).toHaveText("Server", LOAD);
  await press(top(server));
  await expect(server).toHaveURL(/\/company\/settings\/instance\/server$/);

  // What one opened last is in that window. Pinned there, it is behind the round button too, also after a reload.
  await press(place(page, "Tasks"));
  await press(page.getByRole("main").getByText("Order new cards").filter({ visible: true }).first());
  await expect(page).toHaveURL(new RegExp(`/issues/${task.identifier}`));
  await press(place(page, "Tasks"));
  await expect(page).toHaveURL(/\/issues(\?|$)/);
  await press(top(page));
  const pin = behindTop(page).getByRole("button", { name: /^Pin Order new cards/ });
  // Seen without a mouse on its row.
  await expect(pin).toHaveCSS("opacity", "1");
  await press(pin);
  await expect.poll(async () => (await listOf(float, owner)).some((pin) => pin.includes(task.id))).toBe(true);
  await page.reload();
  await press(round(page));
  await expect(more(page).getByRole("heading", { name: "Pinned" })).toBeVisible();
  await expect(more(page).getByRole("link", { name: /Order new cards/ })).toBeVisible();
});

test("the bar gives way while one reads back in a chat, and to the phone's keyboard", async ({ float }) => {
  const { company, owner } = float;
  const smarty = await smartyOf(float, owner);
  const chat = await owner.ok<{ id: string }>("POST", `/api/companies/${company.id}/chats/${smarty.id}`, {});
  for (let line = 1; line <= 24; line++) await owner.ok("POST", `/api/issues/${chat.id}/comments`, { body: `Note ${line}: the oven is hot from six, and the first bread is ready at seven.`, clientRequestId: randomUUID() });
  const page = await openNarrow(owner, "/issues");
  await press(place(page, "Smarty"));
  await expect(page.getByText(/^Note 24:/)).toBeInViewport(LOAD);
  await expect(bar(page)).toBeVisible();
  // The message field starts and ends where the bar does.
  const edges = async (part: Locator) => { const box = (await part.boundingBox())!; return [Math.round(box.x), Math.round(box.x + box.width)]; };
  expect(await edges(page.locator(".paperclip-task-chat-composer").last())).toEqual(await edges(bar(page)));
  const back = page.getByRole("button", { name: "Back to the latest message" });
  await expect(back).toBeHidden();

  // It does not leave with the keyboard in it, nor under a mouse that rests on it.
  await place(page, "Tasks").focus();
  await page.keyboard.press("Tab");
  await expect(bar(page).getByRole("button", { name: "Search" })).toBeFocused();
  await readBack(page);
  await expect(bar(page)).toBeVisible();
  await expect(bar(page).getByRole("button", { name: "Search" })).toBeFocused();
  if (!finger()) {
    await place(page, "Tasks").hover();
    await page.evaluate(() => (document.activeElement as HTMLElement).blur());
    await expect(place(page, "Tasks")).toBeInViewport();
    await expect(bar(page)).not.toHaveAttribute("inert");
    await page.mouse.move(195, 420);
  } else await page.evaluate(() => (document.activeElement as HTMLElement).blur());
  await expect(bar(page)).toBeHidden();

  // The small button leads back, and the keyboard goes on in the bar that takes its place.
  await back.focus();
  await page.keyboard.press("Enter");
  await expect(page.getByText(/^Note 24:/)).toBeInViewport();
  await expect(bar(page)).toBeVisible();
  await expect(place(page, "Smarty")).toBeFocused();
  await press(place(page, "Tasks"));
  await expect(page).toHaveURL(/\/issues/);
  await press(place(page, "Smarty"));
  await expect(page.getByText(/^Note 24:/)).toBeInViewport(LOAD);
  await readBack(page);
  await expect(bar(page)).toBeHidden();
  await press(back);
  await expect(page.getByText(/^Note 24:/)).toBeInViewport();
  await expect(bar(page)).toBeVisible();
  await expect(back).toBeHidden();

  // Playwright has no keyboard of a phone. Only its effect is made here: the part of the page one can see gets smaller.
  const keyboard = (height: number) => page.evaluate((height) => {
    Object.defineProperty(visualViewport!, "height", { configurable: true, value: document.documentElement.clientHeight - height });
    visualViewport!.dispatchEvent(new Event("resize"));
  }, height);
  const field = page.getByTestId("task-chat-composer-input").last().getByRole("textbox");
  const message = page.locator(".paperclip-task-chat-composer").last();
  const bottom = async () => { const box = (await message.boundingBox())!; return box.y + box.height; };
  await press(field);
  await keyboard(336);
  await expect(bar(page)).toBeHidden();
  // The message field stands right on the keyboard, and right above the bar once the keyboard is gone.
  await expect.poll(async () => 844 - 336 - (await bottom())).toBeLessThanOrEqual(16);
  expect(await bottom()).toBeLessThanOrEqual(844 - 336);
  await page.keyboard.type("Thank you");
  await keyboard(0);
  await expect(bar(page)).toBeVisible();
  await expect.poll(async () => (await bar(page).boundingBox())!.y - (await bottom())).toBeGreaterThanOrEqual(4);
  await expect(field).toContainText("Thank you");
});

test("with a keyboard one is in whatever opens, and gets back to where one was", async ({ float }) => {
  const { owner, member } = float;
  await smartyOf(float, owner);
  await smartyOf(float, member);
  await newTask(float, "Order new cards");
  const page = await openNarrow(owner, "/issues");
  await expect(page.getByRole("main").getByText("Order new cards", { exact: true })).toBeVisible(LOAD);
  const key = (name: string) => page.keyboard.press(name);
  const isIn = (part: Locator) => part.evaluate((element) => element.contains(document.activeElement));
  /** Goes once around with Tab. Between the last and the first the browser itself has the keyboard for one step. */
  const staysIn = async (selector: string, steps: number) => {
    const outside = [];
    for (let step = 0; step < steps; step++) {
      await key("Tab");
      const at = await page.evaluate((selector) => { const now = document.activeElement!; return now === document.body || now.closest(selector) ? null : now.outerHTML.slice(0, 120); }, selector);
      if (at) outside.push(at);
    }
    expect(outside).toEqual([]);
  };

  // The panel behind the round button, and the bar under it.
  await round(page).focus();
  await key("Enter");
  await expect(more(page)).toBeFocused();
  await staysIn(".fl-phone", 16);
  await key("Escape");
  await expect(more(page)).toBeHidden();
  await expect(round(page)).toBeFocused();
  await key("Enter");
  await expect(more(page)).toBeFocused();

  // While the bar is changed the keyboard stays with what one moves, takes off and puts on.
  await more(page).getByRole("button", { name: "Change your bar" }).focus();
  await key("Enter");
  await expect(change(page)).toBeFocused();
  const onBar = (name: string) => bar(page).getByRole("button", { name: `Take ${name} off the bar` });
  await onBar("Inbox").focus();
  await key("ArrowRight");
  await expect(places(page)).toHaveText(["Smarty", "Projects", "Inbox", "Tasks", "Search"]);
  await expect(page.locator(".fl-phone").getByRole("status").filter({ hasText: "Inbox" })).toHaveText("Inbox is now number 3 of 5");
  await expect(onBar("Inbox")).toBeFocused();
  await key("Enter");
  await expect(change(page).getByRole("button", { name: "Put Inbox on the bar" })).toBeFocused();
  await key("Enter");
  await expect(onBar("Inbox")).toBeFocused();
  await expect(places(page)).toHaveText(["Smarty", "Projects", "Tasks", "Search", "Inbox"]);
  await staysIn(".fl-phone", 16);
  await expect.poll(async () => { await key("Escape"); return more(page).isVisible(); }).toBe(false);
  await expect(round(page)).toBeFocused();

  // The window behind the button on top.
  await top(page).focus();
  await key("Enter");
  await expect.poll(() => isIn(behindTop(page))).toBe(true);
  await staysIn('[data-mobile-drawer], [data-slot="mobile-drawer-backdrop"]', 16);
  await key("Escape");
  await expect(behindTop(page)).toBeHidden();
  await expect(top(page)).toBeFocused();

  // The page behind is not only covered: nothing on it answers while something is open, and all of it does afterwards.
  const reachable = () => page.getByRole("main").getByText("Order new cards", { exact: true }).evaluate((row) => !row.closest("[inert]"));
  await press(round(page));
  await expect(more(page)).toBeVisible();
  expect(await reachable()).toBe(false);
  await press(round(page));
  await expect(more(page)).toBeHidden();
  expect(await reachable()).toBe(true);
  await expect(page.locator(".paperclip-app-shell > [inert]:not([data-mobile-drawer])")).toHaveCount(0);

  // Search is opened from the bar and gives the keyboard back to it.
  await bar(page).getByRole("button", { name: "Search" }).focus();
  await key("Enter");
  await expect(page.getByRole("dialog", { name: "Search" }).getByRole("combobox")).toBeFocused();
  await key("Escape");
  await expect(bar(page).getByRole("button", { name: "Search" })).toBeFocused();
});

/** What opens has opened. Before that it is smaller than it will be, and what still fades in counts as nothing to see. */
const settled = (page: Page) => page.evaluate(async () => {
  await Promise.all(document.getAnimations().filter((one) => Number.isFinite(one.effect?.getComputedTiming().endTime)).map((one) => one.finished.catch(() => {})));
});
/** What cannot be read or pressed in the frame: too small for a finger, over the edge, cut off, or over another name. */
const hardToUse = async (page: Page, looked: string) => {
  await settled(page);
  return page.evaluate((looked) => {
    const seen = (one: Element) => !one.closest("[inert]") && one.checkVisibility({ visibilityProperty: true, opacityProperty: true });
    const parts = [...document.querySelectorAll(".fl-bar-row, .fl-more, .fl-top, [data-mobile-drawer], .fl-search")].filter(seen);
    const inside = (selector: string) => parts.flatMap((part) => [...part.querySelectorAll<HTMLElement>(selector)]).filter(seen);
    const said = (one: Element) => (one.getAttribute("aria-label") ?? one.textContent ?? "").trim().slice(0, 40);
    const faults: string[] = [];
    if (!parts.some((part) => part.matches(looked) && part.querySelector("a, button"))) faults.push(`nothing to look at in ${looked}`);
    for (const one of inside("a, button, input, [cmdk-item]")) {
      const box = one.getBoundingClientRect();
      if (box.width < 43.5 || box.height < 43.5) faults.push(`too small: ${said(one)} ${Math.round(box.width)} x ${Math.round(box.height)}`);
      if (box.left < 0 || box.right > innerWidth) faults.push(`over the edge: ${said(one)}`);
    }
    for (const sign of inside(".fl-where-mark, .fl-where [data-slot='agent-avatar']")) {
      const box = sign.getBoundingClientRect();
      if (Math.abs(box.width - box.height) > 1) faults.push(`squeezed: ${Math.round(box.width)} x ${Math.round(box.height)}`);
    }
    const names = inside(".fl-place-name, .fl-tiles .fl-badge, .fl-where-name, .fl-more-say, .fl-more h3, .fl-hit-name").map((one) => {
      const words = document.createRange();
      words.selectNodeContents(one);
      const [box, text] = [one.getBoundingClientRect(), words.getBoundingClientRect()];
      if (one.closest(".fl-more") && one.scrollWidth > one.clientWidth + 1) faults.push(`cut short: ${said(one)}`);
      if (box.width < 24 && !one.matches(".fl-badge")) faults.push(`no room: ${said(one)}`);
      if (getComputedStyle(one).overflow === "hidden" && text.height > box.height + 4) faults.push(`cut off: ${said(one)}`);
      // A number has a circle around it. Of a list that scrolls only what it shows counts.
      const seenIn = one.closest(".fl-search-list, .fl-search-foot, .fl-more-list, .fl-more")?.getBoundingClientRect() ?? { top: 0, bottom: innerHeight };
      const [wide, tall] = one.matches(".fl-badge") ? [box, box] : [getComputedStyle(one).overflow === "hidden" ? { left: Math.max(box.left, text.left), right: box.right } : text, text];
      return { one, left: wide.left, right: wide.right, top: Math.max(tall.top, seenIn.top), bottom: Math.min(tall.bottom, seenIn.bottom) };
    });
    for (const [index, a] of names.entries()) for (const b of names.slice(index + 1)) {
      if (a.left < b.right - 1 && b.left < a.right - 1 && a.top < b.bottom - 1 && b.top < a.bottom - 1) faults.push(`over each other: ${said(a.one)} and ${said(b.one)}`);
    }
    return faults;
  }, looked);
};

/** A second browser of this person's, as somebody has set it up who needs the smallest letters big. */
async function signInWith(browser: Browser, float: Float, person: Person, size: { width: number; height: number }) {
  const { baseURL } = test.info().project.use;
  const page = await browser.newPage({ baseURL, viewport: size, isMobile: finger(), hasTouch: finger(), recordVideo: { dir: test.info().outputPath("videos"), size } });
  await page.goto("/auth");
  await page.getByLabel("Email").fill(person.email);
  await page.getByLabel("Password").fill(person.password);
  await press(page.getByRole("button", { name: "Sign In", exact: true }));
  await expect(page).not.toHaveURL(/\/auth/, LOAD);
  await page.goto(float.url("/issues"));
  await expect(bar(page)).toBeVisible(LOAD);
  return page;
}

for (const smallest of [0, 32]) test(`long names can be read and pressed on the narrowest phone${smallest ? `, with no letters under ${smallest} px` : ""}`, async ({ float, browser }) => {
  const { company, owner, admin } = float;
  await admin.ok("PATCH", `/api/companies/${company.id}`, { name: "The Old Bakery At The Corner Of The Market" });
  await owner.ok("POST", `/api/companies/${company.id}/agents`, {
    name: "Olga's Extraordinarily Patient Smarty", adapterType: "process", adapterConfig: { command: process.execPath, args: ["--version"] },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
  });
  const project = await newProject(float, "Website refresh for the spring and the summer");
  // Ten questions wait, so the number at the Inbox has two digits.
  for (let day = 1; day <= 10; day++) await ask(float, await newTask(float, `Order new cards for everybody who works on day ${day}`));
  await saveList(float, owner, ["new-task", "/issues", "/decisions", `project:${company.id}:${project.id}`]);
  const own = await browser.browserType().launch({ channel: test.info().project.use.channel, args: smallest ? [`--blink-settings=minimumFontSize=${smallest}`] : [] });
  try {
    const page = await signInWith(own, float, owner, { width: 320, height: 568 });
    await expect(page.getByRole("main").getByText(/^Order new cards/).last()).toBeVisible(LOAD);
    expect(await hardToUse(page, ".fl-bar-row")).toEqual([]);

    await press(round(page));
    await expect(more(page)).toBeVisible();
    await expect(place(page, "Inbox")).toHaveAccessibleName("Inbox, 10 wait for you");
    // Where the bar has no room for names, the panel has them all.
    await expect(more(page).locator(".fl-place-name").filter({ hasText: "Inbox" })).toHaveCount(smallest ? 1 : 0);
    await expect(places(page).first()).toBeVisible({ visible: !smallest });
    expect(await hardToUse(page, ".fl-more")).toEqual([]);

    await press(more(page).getByRole("button", { name: "Change your bar" }));
    await expect(change(page).getByText("Your bar", { exact: true })).toBeInViewport({ ratio: 1 });
    expect(await hardToUse(page, ".fl-more")).toEqual([]);
    await press(change(page).getByRole("button", { name: "Put Agents on the bar" }));
    await expect((smallest ? change(page) : bar(page)).getByRole("button", { name: "Take Agents off the bar" })).toBeVisible();
    await expectSaved(float, owner, "phone-bar:/decisions /projects /agents/all search");
    await press(round(page));
    await press(round(page));
    await expect(more(page)).toBeHidden();

    await press(top(page));
    await expect(behindTop(page)).toBeVisible();
    expect(await hardToUse(page, "[data-mobile-drawer]")).toEqual([]);
    await page.keyboard.press("Escape");
    await expect(behindTop(page)).toBeHidden();

    await press(round(page));
    await press(more(page).getByRole("button", { name: "Search" }));
    const search = page.getByRole("dialog", { name: "Search" });
    await expect(search.getByRole("combobox")).toBeFocused();
    await page.keyboard.type("order new");
    await expect(search.getByRole("option", { name: /Order new cards/ }).first()).toBeVisible();
    // All of what one types fits into the field.
    expect(await search.getByRole("combobox").evaluate((field: HTMLInputElement) => field.scrollWidth <= field.clientWidth && field.clientWidth > 80)).toBe(true);
    expect(await hardToUse(page, ".fl-search")).toEqual([]);
  } finally {
    await own.close();
  }
});

test("the frame can be read in any color theme, and is solid for who wants nothing to shine through", async ({ float }) => {
  await smartyOf(float, float.owner);
  const page = await openNarrow(float.owner, "/issues");
  // A theme whose cards are the opposite of its page.
  await page.addStyleTag({ content: "html:root, html:root .coordinator-workspace { --background: white; --foreground: black; --card: rgb(0, 0, 90); --card-foreground: rgb(255, 255, 0); }" });
  const paint = (part: Locator) => part.evaluate((element) => {
    const { color, backgroundColor } = getComputedStyle(element);
    const canvas = document.createElement("canvas").getContext("2d", { willReadFrequently: true })!;
    const read = (value: string) => { canvas.clearRect(0, 0, 1, 1); canvas.fillStyle = value; canvas.fillRect(0, 0, 1, 1); return [...canvas.getImageData(0, 0, 1, 1).data]; };
    return { letters: read(color), under: read(backgroundColor) };
  });
  const YELLOW = [255, 255, 0, 255];
  await expect.poll(async () => (await paint(places(page).last())).letters).toEqual(YELLOW);
  expect((await paint(page.locator(".fl-where-name"))).letters).toEqual(YELLOW);
  await press(round(page));
  await expect(more(page)).toBeVisible();
  expect((await paint(more(page).locator(".fl-place-name").first())).letters).toEqual(YELLOW);
  await press(more(page).getByRole("button", { name: "Change your bar" }));
  expect((await paint(change(page).getByText("Your bar", { exact: true }))).letters).toEqual(YELLOW);
  await press(round(page));
  await press(round(page));
  await press(bar(page).getByRole("button", { name: "Search" }));
  const search = page.getByRole("dialog", { name: "Search" });
  await expect(search).toBeVisible();
  // The marked one has the colors of a marked row, the others those of the card.
  expect((await paint(search.locator('[cmdk-item]:not([data-selected="true"]) .fl-hit-name').first())).letters).toEqual(YELLOW);
  await page.keyboard.press("Escape");
  await expect(search).toHaveCount(0);

  const browser = await page.context().newCDPSession(page);
  const wants = (value: "reduce" | "no-preference") => browser.send("Emulation.setEmulatedMedia", { features: [{ name: "prefers-reduced-transparency", value }] });
  const glass = [page.locator(".fl-bar-big"), round(page), top(page)];
  for (const dark of [false, true]) {
    await page.evaluate((dark) => document.documentElement.classList.toggle("dark", dark), dark);
    await wants("no-preference");
    for (const part of glass) await expect.poll(async () => (await paint(part)).under[3]).toBeLessThan(255);
    await wants("reduce");
    for (const part of glass) await expect.poll(async () => (await paint(part)).under[3]).toBe(255);
  }
});

test("in the installed app the window behind the button on top has what a browser would offer", async ({ float }) => {
  const page = await openNarrow(float.reader, "/issues");
  await press(top(page));
  await expect(behindTop(page).getByRole("button", { name: "Refresh" })).toHaveCount(0);
  // The only thing made up here: how an installed app answers when a page asks whether it is one.
  await page.addInitScript(() => {
    const ask = window.matchMedia.bind(window);
    window.matchMedia = (query) => ask(query === "(display-mode: standalone)" ? "all" : query);
  });
  await page.reload();
  await expect(places(page).first()).toBeVisible(LOAD);
  await press(top(page));
  await expect(behindTop(page)).toBeVisible();
  await settled(page);
  for (const name of ["Refresh", "Share", "Open in Browser"]) {
    const box = (await behindTop(page).getByRole("button", { name }).boundingBox())!;
    expect(Math.min(box.width, box.height)).toBeGreaterThanOrEqual(44);
  }
  const loaded = page.waitForEvent("load");
  await press(behindTop(page).getByRole("button", { name: "Refresh" }));
  await loaded;
  await expect(places(page).first()).toBeVisible(LOAD);
});

test("Search on a phone pins what it finds, and asks one's own Smarty only when told to", async ({ float }) => {
  const { company, owner } = float;
  const smarty = await smartyOf(float, owner);
  const task = await newTask(float, "Order new cards");
  const page = await openNarrow(owner, "/issues");
  const search = page.getByRole("dialog", { name: "Search" });
  const open = async (words: string) => {
    await press(bar(page).getByRole("button", { name: "Search" }));
    await expect(search.getByRole("combobox")).toBeFocused();
    await page.keyboard.type(words);
  };
  await open("new cards");
  await press(search.getByRole("button", { name: "Pin Order new cards" }));
  await expect(search.getByRole("button", { name: "Unpin Order new cards" })).toBeVisible();
  await expect.poll(async () => (await listOf(float, owner)).some((pin) => pin.includes(task.id))).toBe(true);
  await press(search.getByRole("button", { name: "Close", exact: true }));
  await page.reload();
  await expect(places(page)).toHaveText(START, LOAD);
  await press(round(page));
  await expect(more(page).getByRole("link", { name: /Order new cards/ })).toBeVisible();
  await press(round(page));

  // Return sends nothing to anybody. Only a press on the Smarty's row does, and then it stands in the chat for good.
  const question = "Did the ovens cool down";
  await open(question);
  await expect(search.getByText("Nothing has this name")).toBeVisible();
  await page.keyboard.press("Enter");
  await expect(page).toHaveURL(/\/search\?q=Did/);
  expect((await owner.ok<{ title: string }[]>("GET", `/api/companies/${company.id}/issues`)).map((each) => each.title)).toEqual(["Order new cards"]);
  await open(question);
  await press(search.getByRole("button", { name: `Ask ${smarty.name}: “${question}”` }));
  await expect(page).toHaveURL(/\/chats\//, LOAD);
  await expect(search).toHaveCount(0);
  await expect(page.getByRole("main").getByText(question).first()).toBeVisible(LOAD);
  await page.reload();
  await expect(page.getByRole("main").getByText(question).first()).toBeVisible(LOAD);
});

test("the window behind the button on top changes the organization, light and dark, and signs out", async ({ float }) => {
  const { admin, member, company } = float;
  const second = await admin.ok<Float["company"]>("POST", "/api/companies", { name: `${company.name} Two` });
  // Without an agent it would greet its owner with the first start.
  await smartyOf({ ...float, company: second }, admin);
  const organizations = async (page: Page, name: string) => {
    await press(top(page));
    await press(behindTop(page).getByRole("button", { name: `Open ${name} organization switcher` }));
  };
  const page = await openNarrow(member, "/issues");
  await organizations(page, company.name);
  await expect(page.getByRole("menuitemradio")).toHaveText([new RegExp(company.name)]);
  await page.keyboard.press("Escape");
  await expect(page.getByRole("menuitemradio")).toHaveCount(0);
  // The next visit does not wait for the server's list: until it arrives, the menu holds what this browser knew.
  let letItArrive = () => {};
  const held = new Promise<void>((resolve) => { letItArrive = resolve; });
  const asked: number[] = [];
  await page.route((url) => url.pathname === "/api/companies", async (route) => {
    const at = asked.push(0) - 1;
    await held;
    const answer = await route.fetch();
    await route.fulfill({ response: answer });
    asked[at] = answer.status();
  });
  await page.reload();
  await expect(places(page).first()).toBeVisible(LOAD);
  await organizations(page, company.name);
  await expect(page.getByRole("menuitemradio")).toHaveText([new RegExp(company.name)]);
  await expect.poll(() => asked[0]).toBe(0);
  letItArrive();
  await expect.poll(() => asked[0]).toBe(200);
  await expect(page.getByRole("menuitemradio")).toHaveText([new RegExp(company.name)]);

  // Somebody with two goes from one to the other, and is still there after a reload.
  const other = await openNarrow(admin, "/issues");
  await organizations(other, company.name);
  await press(other.getByRole("menuitemradio", { name: second.name }));
  await expect(other).toHaveURL(new RegExp(`/${second.issuePrefix}(/|$)`));
  await other.reload();
  await expect(places(other).first()).toBeVisible(LOAD);
  await press(top(other));
  await expect(behindTop(other).getByRole("button", { name: `Open ${second.name} organization switcher` })).toBeVisible();

  // The person's own menu: light and dark stay after a reload, and Sign out closes the app.
  const account = async () => {
    await press(top(page));
    await press(behindTop(page).getByRole("button", { name: "Open account menu" }));
    const menu = page.getByRole("dialog", { name: "Account" });
    await expect(menu).toContainText(member.name);
    return menu;
  };
  await page.reload();
  await expect(places(page).first()).toBeVisible(LOAD);
  const dark = () => page.evaluate(() => document.documentElement.classList.contains("dark"));
  const before = await dark();
  await press((await account()).getByRole("button", { name: "Appearance" }));
  await press(page.getByRole("menuitemradio", { name: before ? "Light" : "Dark" }));
  await expect.poll(dark).toBe(!before);
  await page.reload();
  await expect(places(page).first()).toBeVisible(LOAD);
  expect(await dark()).toBe(!before);
  await press((await account()).getByRole("button", { name: "Sign out" }));
  await expect(page).toHaveURL(/\/auth/, LOAD);
  await page.goto(float.url("/issues"));
  await expect(page).toHaveURL(/\/auth/, LOAD);
  await expect(bar(page)).toHaveCount(0);
});

test("no key reaches the page behind the panel, Change your bar or the window on top", async ({ float }) => {
  await smartyOf(float, float.owner);
  await ask(float, await newTask(float, "Order new cards"));
  const page = await openNarrow(float.owner, "/decisions");
  const card = page.locator("[data-attention-card]");
  await expect(card).toHaveCount(1, LOAD);
  // In the Inbox these two pick the first card and put it away.
  const keys = async () => { for (const key of ["ArrowDown", "y"]) await page.keyboard.press(key); };
  const stillThere = async () => {
    await page.evaluate(() => new Promise((resolve) => requestAnimationFrame(() => requestAnimationFrame(resolve))));
    await expect(card).toHaveCount(1);
  };
  await press(round(page));
  await expect(more(page)).toBeVisible();
  await keys();
  await stillThere();
  await press(more(page).getByRole("button", { name: "Change your bar" }));
  await expect(change(page)).toBeVisible();
  await keys();
  await stillThere();
  await press(round(page));
  await press(round(page));
  await expect(more(page)).toBeHidden();
  await press(top(page));
  await expect(behindTop(page)).toBeVisible();
  // Not on the organization's button: there the arrow opens its menu.
  await behindTop(page).getByRole("link").first().focus();
  await keys();
  await stillThere();
  await page.keyboard.press("Escape");
  await expect(behindTop(page)).toBeHidden();

  // With nothing open they do what they always do.
  await page.evaluate(() => (document.activeElement as HTMLElement).blur());
  await keys();
  await expect(card).toHaveCount(0);
});

test("on a new phone with a slow server, changing the bar loses nothing that has not arrived yet", async ({ float }) => {
  const { company, owner } = float;
  await smartyOf(float, owner);
  const task = await newTask(float, "Order new cards");
  const project = await newProject(float, "Website refresh");
  await saveList(float, owner, ["new-task", "/issues", "/decisions", `task:${company.id}:${task.id}`, `project:${company.id}:${project.id}`,
    `phone-bar:/decisions task::${task.id} /projects project::${project.id}`]);
  let letItArrive = () => {};
  const held = new Promise<void>((resolve) => { letItArrive = resolve; });
  const page = await float.visitor();
  await page.setViewportSize({ width: 390, height: 844 });
  await page.route((url) => /\/issues\/summaries$|\/projects$/.test(url.pathname) && url.pathname.startsWith("/api/"), async (route) => { await held; await route.continue(); });
  await page.goto("/auth");
  await page.getByLabel("Email").fill(owner.email);
  await page.getByLabel("Password").fill(owner.password);
  await press(page.getByRole("button", { name: "Sign In", exact: true }));
  await expect(page).not.toHaveURL(/\/auth/, LOAD);
  await page.goto(float.url("/issues"));
  await expect(place(page, "Projects")).toBeVisible(LOAD);
  await press(round(page));
  await press(more(page).getByRole("button", { name: "Change your bar" }));
  const spot = (name: string) => bar(page).getByRole("button", { name: `Take ${name} off the bar` });
  await drag(page, await middle(spot("Projects")), await middle(spot("Inbox")));
  await expectSaved(float, owner, `phone-bar:/projects /decisions task::${task.id} project::${project.id}`);
  // What has not arrived keeps its place, without a name, and cannot be taken off by mistake.
  await expect(bar(page).getByRole("button", { name: "Not loaded yet" })).toHaveCount(2);
  for (const one of await bar(page).getByRole("button", { name: "Not loaded yet" }).all()) await expect(one).toBeDisabled();
  // On a full bar a new one takes the place of the last one that can be seen.
  await press(change(page).getByRole("button", { name: "Put Agents on the bar" }));
  await expectSaved(float, owner, `phone-bar:/projects /agents/all task::${task.id} project::${project.id}`);
  letItArrive();
  const mine = ["Smarty", "Projects", "Agents", "Order new cards", "Website refresh"];
  await expect(places(page)).toHaveText(mine, LOAD);
  await page.reload();
  await expect(places(page)).toHaveText(mine, LOAD);
});

test("with Responsibilities as home, the Dashboard is behind the round button and can go onto the bar", async ({ float }) => {
  const { admin, owner } = float;
  await smartyOf(float, owner);
  const settings = "/api/instance/settings/experimental";
  const { enableResponsibilities } = await admin.ok<{ enableResponsibilities: boolean }>("GET", settings);
  await admin.ok("PATCH", settings, { enableResponsibilities: true });
  try {
    const page = await openNarrow(owner, "/issues");
    await press(round(page));
    await press(more(page).getByRole("link", { name: "Dashboard" }));
    await expect(page).toHaveURL(/\/responsibilities$/);
    await press(round(page));
    await expect(more(page).getByRole("link", { name: "Dashboard" })).toHaveAttribute("aria-current", "page");
    await press(more(page).getByRole("button", { name: "Change your bar" }));
    await press(change(page).getByRole("button", { name: "Put Dashboard on the bar" }));
    await expectSaved(float, owner, "phone-bar:/decisions /projects /issues /dashboard");
    await page.reload();
    await expect(places(page)).toHaveText([...START.slice(0, 4), "Dashboard"], LOAD);
    await expect(here(page)).toHaveText("Dashboard");
  } finally {
    await admin.ok("PATCH", settings, { enableResponsibilities });
  }
});

test("a person puts their pins in another order, by finger and by keyboard", async ({ float }) => {
  const { company, owner } = float;
  await smartyOf(float, owner);
  const task = await newTask(float, "Order new cards");
  const [spring, summer] = [await newProject(float, "Spring menu"), await newProject(float, "Summer menu")];
  const [aTask, aSpring, aSummer] = [`task:${company.id}:${task.id}`, `project:${company.id}:${spring.id}`, `project:${company.id}:${summer.id}`];
  await saveList(float, owner, ["new-task", "/issues", "/decisions", aTask, aSpring, aSummer]);
  const page = await openNarrow(owner, "/issues");
  await press(round(page));
  const pinned = more(page).locator(".fl-pins .fl-place-name");
  await expect(pinned).toHaveText(["Order new cards", "Spring menu", "Summer menu"], LOAD);
  await press(more(page).getByRole("button", { name: "Change your bar" }));
  const handle = (name: string) => change(page).getByRole("button", { name: `Reorder pinned ${name}` });
  const saved = async () => (await listOf(float, owner)).filter((pin) => !/^(added|phone-bar):|^new-task$/.test(pin));
  const pages = ["/decisions", "/projects", "/issues", "/agents/all", "/routines", "/dashboard"];

  // By finger: the last one goes above the first pin. The panel stays open, also when one pulls down.
  await handle("Summer menu").scrollIntoViewIfNeeded();
  await dragTo(page, handle("Summer menu"), handle("Order new cards"));
  await expect.poll(saved).toEqual([...pages, aSummer, aTask, aSpring]);
  await dragTo(page, handle("Order new cards"), handle("Spring menu"));
  await expect.poll(saved).toEqual([...pages, aSummer, aSpring, aTask]);
  await expect(change(page)).toBeVisible();

  // By keyboard: pick up, one step up, put down. A page and a pin are in the same order, as in the sidebar.
  await handle("Summer menu").focus();
  await page.keyboard.press("Space");
  await expect(handle("Summer menu")).toHaveAttribute("aria-pressed", "true");
  const { y: from, height } = (await handle("Summer menu").boundingBox())!;
  // The list takes the arrow keys a moment after something was picked up. Then it stands exactly one row higher.
  await expect.poll(async () => {
    await settled(page);
    const up = Math.round((from - (await handle("Summer menu").boundingBox())!.y) / height);
    if (up !== 1) await page.keyboard.press(up < 1 ? "ArrowUp" : "ArrowDown");
    return up;
  }, { intervals: [300] }).toBe(1);
  await page.keyboard.press("Space");
  await expect.poll(saved).toEqual([...pages.slice(0, 5), aSummer, "/dashboard", aSpring, aTask]);
  await expect(handle("Summer menu")).toBeFocused();
  // Escape while something is picked up only puts it back.
  await page.keyboard.press("Space");
  await expect(handle("Summer menu")).toHaveAttribute("aria-pressed", "true");
  await expect.poll(async () => { if (await handle("Summer menu").getAttribute("aria-pressed")) await page.keyboard.press("Escape"); return handle("Summer menu").getAttribute("aria-pressed"); }).toBe(null);
  await expect(change(page)).toBeVisible();

  await page.reload();
  await expect(places(page)).toHaveText(START, LOAD);
  await press(round(page));
  await expect(pinned).toHaveText(["Summer menu", "Spring menu", "Order new cards"], LOAD);
  if (!finger()) {
    await page.setViewportSize({ width: 1440, height: 900 });
    const rows = page.getByRole("navigation", { name: "Workspace navigation" }).locator("[data-sortable-handle-id]");
    await expect.poll(() => rows.evaluateAll((all) => all.map((one) => one.getAttribute("aria-label")!.replace("Reorder pinned ", "")))).toEqual(
      ["Inbox", "Projects", "Tasks", "Agents", "Routines", "Summer menu", "Dashboard", "Spring menu", "Order new cards"]);
  }
});

test("with letters never under 32 px, each place says its name while the bar is changed", async ({ float, browser }) => {
  const { company, owner } = float;
  await smartyOf(float, owner);
  const [spring, summer] = [await newProject(float, "Spring menu"), await newProject(float, "Summer menu")];
  await saveList(float, owner, ["new-task", "/issues", "/decisions", `project:${company.id}:${spring.id}`, `project:${company.id}:${summer.id}`,
    `phone-bar:/decisions project::${spring.id} project::${summer.id}`]);
  // Two that begin alike and are not on the bar: they can be told apart before one is chosen.
  const alike = ["Website refresh for spring", "Website refresh for summer"];
  for (const name of alike) await saveList(float, owner, [...await listOf(float, owner), `project:${company.id}:${(await newProject(float, name)).id}`]);
  const own = await browser.browserType().launch({ channel: test.info().project.use.channel, args: ["--blink-settings=minimumFontSize=32"] });
  try {
    const page = await signInWith(own, float, owner, { width: 320, height: 568 });
    await expect(bar(page).getByRole("link")).toHaveCount(4, LOAD);
    await press(round(page));
    for (const name of alike) await expect(more(page).getByRole("link", { name })).toBeVisible();
    expect(await hardToUse(page, ".fl-more")).toEqual([]);
    await press(more(page).getByRole("button", { name: "Change your bar" }));
    const onIt = change(page).locator(".fl-spot .fl-place-name");
    await expect(onIt).toHaveText(["Smarty", "Inbox", "Spring menu", "Summer menu"]);
    for (const name of await onIt.all()) await expect(name).toBeInViewport({ ratio: 1 });
    expect(await hardToUse(page, ".fl-more")).toEqual([]);
    const spot = (name: string) => page.locator(".fl-phone").getByRole("button", { name: `Take ${name} off the bar` });

    // Moved by its handle and by the arrow keys, and taken off by name.
    await spot("Summer menu").focus();
    await page.keyboard.press("ArrowUp");
    await expect(onIt).toHaveText(["Smarty", "Inbox", "Summer menu", "Spring menu"]);
    await expect(spot("Summer menu")).toBeFocused();
    const grip = (name: string) => change(page).locator(".fl-spot").filter({ hasText: name }).locator(".fl-grip");
    await dragTo(page, grip("Summer menu"), grip("Inbox"));
    await expect(onIt).toHaveText(["Smarty", "Summer menu", "Inbox", "Spring menu"]);
    await press(spot("Spring menu"));
    await expect(onIt).toHaveText(["Smarty", "Summer menu", "Inbox"]);
    await expectSaved(float, owner, `phone-bar:project::${summer.id} /decisions`);
  } finally {
    await own.close();
  }
});

test("with letters never under 32 px, a refusal covers nothing that the keyboard reaches", async ({ float, browser }) => {
  const { owner } = float;
  await smartyOf(float, owner);
  const page = await openNarrow(owner, "/issues");
  await expect.poll(async () => (await listOf(float, owner)).some((pin) => pin.startsWith("added:"))).toBe(true);
  const list = await listOf(float, owner);
  await saveList(float, owner, [...list, ...Array.from({ length: 4096 - list.length }, (_, index) => `gone:${index}`)]);
  await page.close();
  const own = await browser.browserType().launch({ channel: test.info().project.use.channel, args: ["--blink-settings=minimumFontSize=32"] });
  try {
    // The smallest phone, a usual one, and the smallest one held sideways.
    for (const size of [{ width: 320, height: 568 }, { width: 390, height: 844 }, { width: 568, height: 320 }]) {
      const page = await signInWith(own, float, owner, size);
      await round(page).focus();
      await page.keyboard.press("Enter");
      await more(page).getByRole("button", { name: "Change your bar" }).focus();
      await page.keyboard.press("Enter");
      const inbox = change(page).getByRole("button", { name: "Take Inbox off the bar" });
      await inbox.focus();
      await page.keyboard.press("Enter");
      const alert = change(page).getByRole("alert");
      await expect(alert).toContainText("Couldn’t save");
      await expect(alert).toBeInViewport({ ratio: 0.99 });
      await expect(inbox).toBeVisible();
      await settled(page);
      // From one button to the next: the middle of each can be seen, until the keyboard is on the round button again.
      const hidden: string[] = [];
      let steps = 0;
      for (; steps < 40; steps++) {
        await page.keyboard.press("Tab");
        const at = await page.evaluate(() => {
          const one = document.activeElement!;
          const { left, top, width, height } = one.getBoundingClientRect();
          return { name: one.getAttribute("aria-label") ?? one.className, seen: one.contains(document.elementFromPoint(left + width / 2, top + height / 2)) };
        });
        if (!at.seen) hidden.push(at.name);
        if (at.name === "Done") break;
      }
      expect(hidden, `${size.width} x ${size.height}`).toEqual([]);
      expect(steps).toBeGreaterThan(8);
      expect(steps).toBeLessThan(40);
      await page.close();
    }
  } finally {
    await own.close();
  }
});

test("without the look, Settings has its own way back to the list", async ({ float }) => {
  const page = await openNarrow(float.owner, "/issues");
  // The page as a server sends it that has the short menus and not the look.
  await page.context().route((url) => url.pathname === float.url("/company/settings/instance/profile"), async (route) => {
    const answer = await route.fetch();
    await route.fulfill({ response: answer, body: (await answer.text()).replace(" data-ui-float", "") });
  });
  await page.goto(float.url("/company/settings/instance/profile"));
  await expect(page.getByRole("main")).toBeVisible(LOAD);
  expect(await page.evaluate(() => [document.documentElement.hasAttribute("data-ui-float"), Boolean(document.querySelector('meta[name="paperclip-hidden-menus"]'))])).toEqual([false, true]);
  await press(page.getByRole("navigation", { name: "Settings" }).getByRole("link", { name: "Settings" }));
  await expect(page).toHaveURL(/\/company\/settings\/instance\/home$/);
});

test("Search opened from the panel gives the keyboard back to the round button, each time", async ({ float }) => {
  await smartyOf(float, float.owner);
  const page = await openNarrow(float.owner, "/issues");
  await page.setViewportSize({ width: 320, height: 568 });
  await round(page).focus();
  // The first time its code is still on the way, after that it opens at once.
  for (let time = 1; time <= 3; time++) {
    await page.keyboard.press("Enter");
    await expect(more(page)).toBeFocused();
    await more(page).getByRole("button", { name: "Search" }).focus();
    await page.keyboard.press("Enter");
    const opened = page.getByRole("dialog", { name: "Search" });
    await expect(opened).toBeVisible();
    await expect(more(page)).toBeHidden();
    await expect.poll(() => opened.evaluate((one) => one.contains(document.activeElement))).toBe(true);
    await page.keyboard.press("Escape");
    await expect(opened).toBeHidden();
    await expect(round(page)).toBeFocused();
  }
});
