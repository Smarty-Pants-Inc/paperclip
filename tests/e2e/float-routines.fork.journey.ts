import type { Locator, Page } from "@playwright/test";
import { expect, test, type Float } from "./float.shared";
import { backTo, goTo } from "./float.ways";

// Routines, one routine, and the windows for a new routine, for editing one and for its webhook. People get there from
// the sidebar, do what each screen is for and find it saved after a reload. Owner and member may do the same here; the
// reader sees the same pages and is refused every change. No webhook key is ever brought to the screen: it would be
// filmed. The agent is a stand-in that is never woken, so nothing runs.

const main = (page: Page) => page.getByRole("main");
const heading = (page: Page, name: string) => main(page).getByRole("heading", { level: 1, name, exact: true });
const rowFor = (page: Page, title: string) => main(page).getByRole("link", { name: new RegExp(title) });
const switchFor = (page: Page, title: string) => main(page).getByRole("switch", { name: title, exact: true });
const onSwitch = (page: Page) => main(page).getByRole("switch", { name: "On", exact: true });
/** One of the windows, by its title. */
const windowNamed = (page: Page, name: string) => page.getByRole("dialog", { name });
const picture = (page: Page, name: string) => page.screenshot({ path: test.info().outputPath(`${name}.png`) });

/** The way a person gets there: the sidebar, which a phone opens first. */
async function toRoutines(page: Page) {
  await goTo(page, "Routines");
  await expect(heading(page, "Routines")).toBeVisible({ timeout: 45_000 });
}

/** A finger needs 44 px. The repository's build has no theme styles, so the app's own styles have to give it. */
async function fingerSized(...controls: Locator[]) {
  if (test.info().project.name !== "phone") return;
  for (const control of controls) {
    await expect(control).toBeVisible();
    // Measured once the window has finished growing into place.
    await expect.poll(async () => {
      const box = await control.boundingBox();
      return Math.round(Math.min(box!.width, box!.height));
    }, { message: `${control} is at least 44 px high and wide` }).toBeGreaterThanOrEqual(44);
  }
}

/** An open window holds the keyboard, and closing it gives the keyboard back to what opened it. */
async function closesAndGivesBack(page: Page, window_: Locator, opener: Locator) {
  await expect.poll(() => window_.evaluate((e) => e.contains(document.activeElement))).toBe(true);
  await page.keyboard.press("Escape");
  await expect(window_).toHaveCount(0);
  await expect(opener).toBeFocused();
}

/** What lies outside the screen or spills out of its box, or has no width at all, in the window on top or else in the page. */
const outOfSight = (page: Page) => page.evaluate(() => {
  const top = [...document.querySelectorAll('[role="dialog"]')].pop();
  const all = [...(top ?? document.querySelector("main")!).querySelectorAll("b,small,p,h1,h2,a,span,label,button,input,textarea,[role=switch],.fl-line > div")]
    .filter((e) => e.checkVisibility({ visibilityProperty: true }) && !e.closest('[hidden],[inert],[aria-hidden=true],.sr-only,[class*=_placeholder]') && !e.matches(".sr-only"))
    .filter((e) => !e.matches("span,label") || (e as HTMLElement).innerText.trim() !== "");
  const width = Math.min(document.documentElement.clientWidth, top?.getBoundingClientRect().right ?? Infinity);
  const spills = (e: Element) => e.matches("p,h1,h2,button:not([role=switch]),.fl-line > span") && getComputedStyle(e).overflowX === "visible" && (e.scrollWidth > e.clientWidth + 1 || (e.matches("button") && e.scrollHeight > e.clientHeight + parseFloat(getComputedStyle(e).fontSize) / 2));
  // Words stacked a letter or two to a line.
  const stacked = (e: Element, box: DOMRect) => e.matches("span,p,small,b,label,a,.fl-line > div") && (e as HTMLElement).innerText.trim().length > 8 && box.width < 80 && box.height > 2 * box.width;
  return all.filter((e) => { const box = e.getBoundingClientRect(); return box.width < 1 || box.right > width + 1 || box.left < -1 || spills(e) || stacked(e, box); })
    .map((e) => (e as HTMLElement).innerText || e.getAttribute("aria-label") || e.outerHTML.slice(0, 160));
});

/** What can't be brought on screen and pressed, in the window on top or else in the page; and a window's parts on each other. */
const outOfReach = (page: Page) => page.evaluate(() => {
  const top = [...document.querySelectorAll('[role="dialog"]')].pop();
  const found = [...(top ?? document.querySelector("main")!).querySelectorAll("button,a,input,textarea,[role=switch]")]
    .filter((e) => e.checkVisibility({ visibilityProperty: true }) && !e.closest('[inert],[aria-hidden=true],.sr-only') && !e.matches(".sr-only,:disabled"))
    .filter((e) => {
      e.scrollIntoView({ block: "center", inline: "nearest" });
      // A person can't scroll a box that hides what doesn't fit, so take that part of the scroll back.
      for (let up = e.parentElement; up; up = up.parentElement) {
        const style = getComputedStyle(up);
        if (/hidden|clip/.test(style.overflowY)) up.scrollTop = 0;
        if (/hidden|clip/.test(style.overflowX)) up.scrollLeft = 0;
      }
      const box = e.getClientRects()[0]!; // the first line of a link that wraps
      const hit = document.elementFromPoint(box.left + Math.min(box.width, innerWidth - box.left) / 2, box.top + box.height / 2);
      return !hit || !e.contains(hit);
    })
    .map((e) => (e as HTMLElement).innerText || e.getAttribute("aria-label") || e.outerHTML.slice(0, 120));
  const parts = [...(top?.querySelectorAll(":scope > :is([data-slot=dialog-header], .overflow-y-auto, footer, [data-slot=dialog-footer])") ?? [])]
    .map((e) => e.getBoundingClientRect());
  for (let i = 1; i < parts.length; i++) if (parts[i]!.top < parts[i - 1]!.bottom - 1) found.push(`part ${i} of the window lies on the one above`);
  for (const [i, part] of parts.entries()) if (part.height < 60) found.push(`part ${i} of the window is ${Math.round(part.height)} px high`);
  return found;
});

/** What can be pressed in the window on top, or else in the page, but can't be seen. */
const unseen = (page: Page) => page.evaluate(() => {
  const top = [...document.querySelectorAll('[role="dialog"]')].pop() ?? document.querySelector("main")!;
  return [...top.querySelectorAll("button,a,[role=switch]")]
    .filter((e) => e.checkVisibility({ visibilityProperty: true }) && !e.closest("[inert],[aria-hidden=true],.sr-only"))
    .filter((e) => { for (let at: Element | null = e; at; at = at.parentElement) if (getComputedStyle(at).opacity === "0") return true; return false; })
    .map((e) => e.getAttribute("aria-label") || (e as HTMLElement).innerText);
});

/** The titles of the list's lines, as they stand. */
const titles = (page: Page) => main(page).locator(".fl-routine b");

/** A value at the right of a line has room to be read: it is not a letter or two to a line. */
async function valueReadable(page: Page, value: string) {
  const box = (await main(page).getByText(value, { exact: true }).boundingBox())!;
  expect(box.width, `${value} is wide enough to read`).toBeGreaterThanOrEqual(80);
}

/** Our own texts whose lines would lie on each other: the line is lower than the letters. */
const crampedLines = (page: Page) => page.evaluate(() =>
  [...document.querySelectorAll(".fl-routine .fl-row-main :is(b, small), .fl-title p, .fl-line, .fl-line small, .fl-foot, .fl-removed")]
    .filter((e) => parseFloat(getComputedStyle(e).lineHeight) < 1.2 * parseFloat(getComputedStyle(e).fontSize))
    .map((e) => (e as HTMLElement).innerText));

/** Back from one routine by the line at the top. */
async function backToList(page: Page) {
  await backTo(page, "Routines").click();
  await expect(heading(page, "Routines")).toBeVisible();
}

async function openRoutine(page: Page, title: string) {
  await rowFor(page, title).click();
  await expect(heading(page, title)).toBeVisible();
}

/**
 * The team's agent for the routines. A company's first agent becomes its maker's own, and only that person gives it
 * work, so the administrator's comes first and the team's reports to it.
 */
async function agentFor(float: Float) {
  const make = (name: string, extra: Record<string, unknown> = {}) =>
    float.admin.ok<{ id: string }>("POST", `/api/companies/${float.company.id}/agents`, {
      name, adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", "process.exit(0)"], graceSec: 1 },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } }, ...extra,
    });
  const first = await make("Helper");
  return make("Shop", { reportsTo: first.id });
}

async function routineFor(float: Float, title: string, assigneeAgentId: string | null, trigger?: Record<string, unknown>, extra: Record<string, unknown> = {}) {
  const routine = await float.owner.ok<{ id: string }>("POST", `/api/companies/${float.company.id}/routines`, { title, assigneeAgentId, ...extra });
  if (trigger) await float.owner.ok("POST", `/api/routines/${routine.id}/triggers`, trigger);
  return routine.id;
}

const DAILY = { kind: "schedule", cronExpression: "0 6 * * *", timezone: "UTC" };
type Saved = { title: string; status: string; env: Record<string, unknown> | null };

test("an owner comes to an empty page, makes a routine with a time and finds it again", async ({ float }) => {
  await agentFor(float);
  const page = await float.owner.open("/inbox");
  await toRoutines(page);
  await expect(main(page).getByRole("heading", { name: "No active routines" })).toBeVisible();
  await picture(page, "list-empty");

  const newRoutine = main(page).getByRole("button", { name: "New routine" });
  await newRoutine.click();
  const form = windowNamed(page, "New routine");
  await fingerSized(form.getByRole("button", { name: "Close" }), form.getByRole("button", { name: "Cancel" }), form.getByRole("button", { name: "Create routine" }));
  if (test.info().project.name === "phone") {
    // The cross stands in the middle of its button.
    const [button, cross] = [await form.getByRole("button", { name: "Close" }).boundingBox(), await form.getByRole("button", { name: "Close" }).locator("svg").boundingBox()];
    expect(Math.abs(button!.x + button!.width / 2 - (cross!.x + cross!.width / 2))).toBeLessThanOrEqual(1);
    expect(Math.abs(button!.y + button!.height / 2 - (cross!.y + cross!.height / 2))).toBeLessThanOrEqual(1);
  }
  await closesAndGivesBack(page, form, newRoutine);
  await newRoutine.click();
  await form.getByLabel("Title").fill("Write the numbers");
  await form.getByRole("button", { name: "Choose an agent" }).click();
  await page.getByRole("button", { name: "Shop", exact: true }).click();
  await form.getByRole("button", { name: "Add schedule" }).click();
  await picture(page, "new-routine");
  await form.getByRole("button", { name: "Create routine" }).click();

  await expect(heading(page, "Write the numbers")).toBeVisible();
  await expect(main(page).getByRole("button", { name: /Change schedule: Weekdays at 9:00 AM/ })).toBeVisible();
  await backToList(page);
  const row = rowFor(page, "Write the numbers");
  await expect(row).toContainText("Weekdays at 9:00 AM");
  await expect(row).toContainText("Shop");
  await expect(main(page).getByText("1 of 1 is on")).toBeVisible();
  await page.reload();
  await expect(rowFor(page, "Write the numbers")).toContainText("Weekdays at 9:00 AM");
  await expect(switchFor(page, "Write the numbers")).toHaveAttribute("aria-checked", "true");
  await picture(page, "list-one");
});

test("a member switches routines in the list, and finds them saved", async ({ float }) => {
  const agent = await agentFor(float);
  const daily = await routineFor(float, "Write the numbers", agent.id, DAILY);
  await routineFor(float, "Count the stock", agent.id);
  await routineFor(float, "Call Tokyo", agent.id, { kind: "schedule", cronExpression: "0 6 * * *", timezone: "Asia/Tokyo" });
  await routineFor(float, "Close the summer books", agent.id, { kind: "schedule", cronExpression: "0 9 1 7 *", timezone: "Europe/London" });
  await routineFor(float, "Import the orders", agent.id, { kind: "api" });
  // A fixed offset: the zone "Etc/GMT+5" is five hours behind UTC, against what its name seems to say.
  const behind = await routineFor(float, "Post the parcels", agent.id, { kind: "schedule", cronExpression: "0 9 * * *", timezone: "Etc/GMT+5" });
  const ahead = await routineFor(float, "Pay the bills", agent.id, { kind: "schedule", cronExpression: "0 9 * * *", timezone: "Etc/GMT-5" });
  // The server takes a zone in any spelling and keeps it. The list means the same zone.
  const spelled = await routineFor(float, "Weigh the flour", agent.id, { kind: "schedule", cronExpression: "0 9 * * *", timezone: "Etc/gmt+5" });
  await routineFor(float, "Write to Osaka", agent.id, { kind: "schedule", cronExpression: "0 6 * * *", timezone: "asia/tokyo" });
  await routineFor(float, "Call the mill", agent.id, { kind: "schedule", cronExpression: "0 6 * * *", timezone: "Europe/Kyiv" });
  await routineFor(float, "Thank a customer", null);
  const old = await routineFor(float, "Old holiday banner", agent.id);
  await float.owner.ok("PATCH", `/api/routines/${old}`, { status: "archived" });
  const saved = async () => (await float.member.ok<Saved>("GET", `/api/routines/${daily}`)).status;

  const page = await float.member.open("/inbox");
  await toRoutines(page);
  await expect(rowFor(page, "Write the numbers")).toContainText("Every day at 6:00 AM");
  await expect(rowFor(page, "Count the stock")).toContainText("Only when you start it");
  await expect(rowFor(page, "Thank a customer")).toContainText("No agent");
  // A time that runs in another zone than this browser's says which.
  await expect(rowFor(page, "Call Tokyo")).toContainText("Every day at 6:00 AM Tokyo time");
  // A zone is named by its place: a short name such as "GMT" would be wrong for half the year.
  await expect(rowFor(page, "Close the summer books")).toContainText("0 9 1 7 * London time");
  await expect(rowFor(page, "Import the orders")).toContainText("API call");
  // A fixed offset says how far from UTC it runs, the same way round as the server runs it.
  const runsAtUtcHour = async (id: string) =>
    new Date((await float.member.ok<{ triggers: { nextRunAt: string }[] }>("GET", `/api/routines/${id}`)).triggers[0]!.nextRunAt).getUTCHours();
  expect(await runsAtUtcHour(behind)).toBe(14);
  expect(await runsAtUtcHour(ahead)).toBe(4);
  await expect(rowFor(page, "Post the parcels")).toContainText("9:00 AM UTC\u22125");
  await expect(rowFor(page, "Pay the bills")).toContainText("9:00 AM UTC+5");
  expect(await runsAtUtcHour(spelled)).toBe(14);
  await expect(rowFor(page, "Weigh the flour")).toContainText("9:00 AM UTC\u22125");
  await expect(rowFor(page, "Write to Osaka")).toContainText("6:00 AM Tokyo time");
  await expect(rowFor(page, "Call the mill")).toContainText("6:00 AM Kyiv time");
  // The offset stays in one piece where a narrow line wraps.
  for (const title of ["Post the parcels", "Pay the bills"]) {
    expect(await rowFor(page, title).locator("small").evaluate((e) => {
      const words = e.firstChild!.textContent!;
      const range = document.createRange();
      range.setStart(e.firstChild!, words.indexOf("UTC"));
      range.setEnd(e.firstChild!, words.indexOf(" ·", words.indexOf("UTC")));
      return range.getClientRects().length;
    })).toBe(1);
  }
  await expect(main(page).getByText("10 of 11 are on")).toBeVisible();
  await picture(page, "list");

  await switchFor(page, "Write the numbers").click();
  await expect(main(page).getByText("9 of 11 are on")).toBeVisible();
  await page.reload();
  await expect(switchFor(page, "Write the numbers")).toHaveAttribute("aria-checked", "false");
  expect(await saved()).toBe("paused");
  await switchFor(page, "Write the numbers").click();
  await expect(main(page).getByText("10 of 11 are on")).toBeVisible();
  await page.reload();
  await expect(switchFor(page, "Write the numbers")).toHaveAttribute("aria-checked", "true");
  expect(await saved()).toBe("active");

  await switchFor(page, "Thank a customer").click();
  await expect(page.getByText("Default agent required")).toBeVisible();
  await expect(switchFor(page, "Thank a customer")).toHaveAttribute("aria-checked", "false");

  await expect(rowFor(page, "Old holiday banner")).toHaveCount(0);
  await main(page).getByRole("button", { name: "Show archived (1)" }).click();
  await expect(rowFor(page, "Old holiday banner")).toContainText("Archived");
  await expect(switchFor(page, "Old holiday banner")).toBeDisabled();

  // Letters on a card take the card's own color, whatever a theme makes it.
  await page.addStyleTag({ content: "* { --card-foreground: rgb(1, 2, 3) !important; }" });
  await expect(rowFor(page, "Count the stock").locator("b")).toHaveCSS("color", "rgb(1, 2, 3)");

  // The old address of the recent runs still leads to them.
  await page.goto(float.url("/routines?tab=runs"));
  await expect(page).not.toHaveURL(/routines\?tab=runs/);
});

test("a member follows an old link with a filter or a search, and sees what it asks for", async ({ float }) => {
  const agent = await agentFor(float);
  await routineFor(float, "Write the numbers", agent.id, DAILY);
  const stock = await routineFor(float, "Count the stock", agent.id, undefined, {
    description: "Count the till at {{shop}} too.",
    variables: [{ name: "shop", label: "Which shop location the numbers are to be checked for this time", type: "text", defaultValue: "City hall", required: false }],
  });
  await routineFor(float, "Thank a customer", null);
  const old = await routineFor(float, "Old holiday banner", agent.id);
  await float.owner.ok("PATCH", `/api/routines/${old}`, { status: "archived" });
  const folder = await float.owner.ok<{ id: string }>("POST", `/api/companies/${float.company.id}/folders`, { kind: "routine", name: "Bookkeeping" });
  await float.owner.ok("POST", `/api/companies/${float.company.id}/folders/items/move`, { kind: "routine", itemId: stock, folderId: folder.id });

  const page = await float.member.open("/inbox");
  const showing = main(page).locator(".fl-narrowed");
  const everything = ["Count the stock", "Thank a customer", "Write the numbers"];
  const follow = async (query: string, words: string, found: string[]) => {
    await page.goto(float.url(`/routines?${query}`));
    await expect(showing).toContainText(words, { timeout: 45_000 });
    await expect(titles(page)).toHaveText(found);
  };

  await follow("filters=1&statuses=archived&groupBy=none", "Archived", ["Old holiday banner"]);
  await expect(main(page).getByRole("button", { name: /archived/ })).toHaveCount(0);
  await picture(page, "link-archived");
  const all = showing.getByRole("link", { name: "Show all" });
  await fingerSized(all);
  const [said, back, list] = [(await showing.locator("p").boundingBox())!, (await all.boundingBox())!, (await main(page).locator(".fl-group").boundingBox())!];
  expect(Math.abs(said.y + said.height / 2 - (back.y + back.height / 2)), "the words and the way back stand on one line").toBeLessThanOrEqual(1);
  expect(Math.abs(back.x + back.width - (list.x + list.width)), "the way back ends where the list ends").toBeLessThanOrEqual(1);
  await all.click();
  await expect(titles(page)).toHaveText(everything);
  await expect(showing).toHaveCount(0);

  await follow("q=stock", "“stock”", ["Count the stock"]);
  // A word that only the instructions hold finds the routine too.
  await follow("filters=1&q=till", "“till”", ["Count the stock"]);
  await follow(`filters=1&agents=${agent.id}&sortDir=desc`, "Shop", ["Write the numbers", "Count the stock"]);
  await follow("filters=1&statuses=paused&agents=__none", "No default agent", ["Thank a customer"]);
  await follow(`folder=${folder.id}`, "Bookkeeping", ["Count the stock"]);
  // A new routine made while a folder is open goes into that folder, as on today's page.
  await main(page).getByRole("button", { name: "New routine" }).click();
  const form = windowNamed(page, "New routine");
  await form.getByLabel("Title").fill("New ledger");
  await form.getByRole("button", { name: "Create routine" }).click();
  await expect(heading(page, "New ledger")).toBeVisible();
  await follow(`folder=${folder.id}`, "Bookkeeping", ["Count the stock", "New ledger"]);
  await follow("filters=1&q=nothing-like-this", "nothing-like-this", []);
  await expect(main(page).getByRole("heading", { name: "No routine matches" })).toBeVisible();

  // Under About a long question leaves its value room to be read.
  await page.goto(float.url(`/routines/${stock}`));
  await expect(main(page).getByRole("heading", { level: 2, name: "About" })).toBeVisible();
  await main(page).getByText("Usually City hall", { exact: true }).scrollIntoViewIfNeeded();
  await valueReadable(page, "Usually City hall");
  await picture(page, "about");
});

test("a member opens a routine, switches it, edits it and runs it", async ({ float }) => {
  const agent = await agentFor(float);
  const id = await routineFor(float, "Write the numbers", agent.id, DAILY, { env: { REPORT_NAME: { type: "plain", value: "daily" } } });
  const saved = () => float.member.ok<Saved>("GET", `/api/routines/${id}`);

  const page = await float.member.open("/inbox");
  await toRoutines(page);
  await openRoutine(page, "Write the numbers");
  await expect(main(page).getByText(/Next run/)).toBeVisible();
  await expect(main(page).getByRole("button", { name: /Change schedule: Every day at 6:00 AM/ })).toBeVisible();
  await expect(main(page).getByRole("heading", { level: 2, name: "Repeats" })).toBeVisible();
  await picture(page, "one");

  await onSwitch(page).click();
  await expect(onSwitch(page)).toHaveAttribute("aria-checked", "false");
  await page.reload();
  await expect(main(page).getByText(/^Paused · /)).toBeVisible();
  await onSwitch(page).click();
  await expect(onSwitch(page)).toHaveAttribute("aria-checked", "true");

  const edit = page.getByRole("button", { name: "Edit routine" });
  const more = page.getByRole("button", { name: "More routine actions" });
  // On a phone today's button shows its sign alone and has no name, so it is found by its place: after the menu.
  const runNow = more.locator("xpath=following-sibling::button[1]");
  await fingerSized(edit, more, runNow);
  await more.click();
  await fingerSized(page.getByRole("menuitem", { name: "Version history" }), page.getByRole("menuitem", { name: "Archive routine" }));
  await closesAndGivesBack(page, page.getByRole("menu"), more);

  // While the small window of a schedule is open, the page behind it can't be pressed.
  const schedule = main(page).getByRole("button", { name: /Change schedule/ });
  await schedule.click();
  await expect(page.getByRole("button", { name: "Save schedule" })).toBeVisible();
  await expect(page.locator("body")).toHaveCSS("pointer-events", "none");
  await fingerSized(page.getByRole("button", { name: "Save schedule" }), page.getByRole("button", { name: "Remove schedule" }));
  await closesAndGivesBack(page, page.getByRole("dialog").filter({ has: page.getByRole("button", { name: "Save schedule" }) }), schedule);

  await edit.click();
  const form = windowNamed(page, "Edit routine");
  await expect(form.getByText("Repeats")).toBeVisible();
  await expect(form.getByText("Secrets")).toBeHidden();
  await expect(form.getByRole("button", { name: "Add webhook" })).toHaveCount(0);
  await fingerSized(form.getByRole("button", { name: "Close" }), form.getByRole("button", { name: "Cancel" }), form.getByRole("button", { name: "Remove schedule" }));
  await closesAndGivesBack(page, form, edit);
  await edit.click();
  await form.getByLabel("Title").fill("Write the day's numbers");
  await picture(page, "edit");
  await form.getByRole("button", { name: "Save changes" }).click();
  await expect(heading(page, "Write the day's numbers")).toBeVisible();
  await page.reload();
  await expect(heading(page, "Write the day's numbers")).toBeVisible();
  // What the form no longer shows is still saved.
  expect((await saved()).env).toEqual({ REPORT_NAME: { type: "plain", value: "daily" } });

  await runNow.click();
  const run = windowNamed(page, "Run routine");
  await fingerSized(run.getByRole("button", { name: "Close" }), run.getByRole("button", { name: "Run routine" }));
  await closesAndGivesBack(page, run, runNow);
  await runNow.click();
  await run.getByRole("button", { name: "Run routine" }).click();
  await expect(main(page).getByRole("list", { name: "Tasks created by this routine" })).toContainText("Write the day's numbers");
  await page.reload();
  // The list of runs is fetched anew here; on a busy machine that has taken more than the usual 10 s.
  await expect(main(page).getByRole("list", { name: "Tasks created by this routine" })).toContainText("Write the day's numbers", { timeout: 30_000 });
  await backToList(page);
  // A phone's line has no room for the last run.
  if (test.info().project.name === "computer") await expect(rowFor(page, "Write the day's numbers")).toContainText("Last run");
});

test("a member opens a routine's webhook, pauses it and resumes it", async ({ float }) => {
  const agent = await agentFor(float);
  const failing = await routineFor(float, "A payment fails", agent.id, { kind: "webhook", label: "Online shop" });
  await float.owner.ok("POST", `/api/routines/${failing}/triggers`, { kind: "webhook", signingMode: "github_hmac", label: "Orders" });
  await routineFor(float, "Import the orders", agent.id, { kind: "api" });

  const page = await float.member.open("/inbox");
  await toRoutines(page);
  await expect(rowFor(page, "A payment fails")).toContainText("Webhook: Online shop, Webhook: Orders");
  await openRoutine(page, "A payment fails");
  const webhook = main(page).getByRole("button", { name: "Open Webhook · Online shop" });
  await webhook.click();
  const box = windowNamed(page, "Webhook · Online shop");
  await expect(box.getByText("Webhook URL")).toBeVisible();
  await expect(box.getByRole("button", { name: "Replace key" })).toBeVisible();
  await picture(page, "webhook-window");
  await fingerSized(box.getByRole("button", { name: "Close" }), box.getByRole("button", { name: "Replace key" }), box.getByRole("button", { name: "Pause" }), box.getByRole("button", { name: "Done" }));
  await closesAndGivesBack(page, box, webhook);
  await webhook.click();
  await box.getByRole("button", { name: "Pause" }).click();
  await expect(box.getByRole("button", { name: "Resume" })).toBeVisible();
  await box.getByRole("button", { name: "Done" }).click();

  await page.reload();
  await expect(webhook).toContainText("Paused");
  await backToList(page);
  await expect(rowFor(page, "A payment fails")).toContainText("Webhook: Orders");
  await openRoutine(page, "A payment fails");
  await webhook.click();
  await box.getByRole("button", { name: "Resume" }).click();
  await expect(box.getByRole("button", { name: "Pause" })).toBeVisible();
  await box.getByRole("button", { name: "Done" }).click();
  await page.reload();
  await expect(webhook).toContainText("Waiting for the first event");

  // In the form, a webhook's own remove button is there for a finger, which cannot point first.
  await page.getByRole("button", { name: "Edit routine" }).click();
  const remove = windowNamed(page, "Edit routine").getByRole("button", { name: "Remove Webhook · Online shop" });
  const github = windowNamed(page, "Edit routine").getByRole("button", { name: "Remove GitHub webhook · Orders" });
  await fingerSized(remove, github);
  await expect(github).toHaveCSS("opacity", "1");
  await expect.poll(() => unseen(page)).toEqual([]);
  await picture(page, "webhooks-in-form");
  await page.keyboard.press("Escape");
  await expect(windowNamed(page, "Edit routine")).toHaveCount(0);

  // The small window of an API call holds the page behind it too.
  await backToList(page);
  await openRoutine(page, "Import the orders");
  const call = main(page).getByRole("button", { name: "Change API" });
  await call.click();
  const small = page.getByRole("dialog").filter({ has: page.getByRole("button", { name: "Remove", exact: true }) });
  await expect(small).toBeVisible();
  await expect(page.locator("body")).toHaveCSS("pointer-events", "none");
  await fingerSized(small.getByRole("button", { name: "Remove", exact: true }), small.getByRole("button", { name: "Pause" }));
  await closesAndGivesBack(page, small, call);
});

test("a reader sees the routines and is refused every change", async ({ float }) => {
  const agent = await agentFor(float);
  const id = await routineFor(float, "Write the numbers", agent.id, DAILY);
  const routines = `/api/companies/${float.company.id}/routines`;

  const page = await float.reader.open("/inbox");
  await toRoutines(page);
  await expect(rowFor(page, "Write the numbers")).toContainText("Every day at 6:00 AM");
  await switchFor(page, "Write the numbers").click();
  await expect(page.getByText("Couldn’t change the routine")).toBeVisible();
  await picture(page, "reader-refused-in-list");
  await page.reload();
  await expect(switchFor(page, "Write the numbers")).toHaveAttribute("aria-checked", "true");

  await main(page).getByRole("button", { name: "New routine" }).click();
  const form = windowNamed(page, "New routine");
  await form.getByLabel("Title").fill("Not mine to make");
  await form.getByRole("button", { name: "Create routine" }).click();
  await expect(form.getByRole("alert")).toContainText(/permission|access|read-only/i);
  await picture(page, "reader-refused-in-form");
  await page.reload();
  await expect(rowFor(page, "Write the numbers")).toBeVisible();
  await expect(rowFor(page, "Not mine to make")).toHaveCount(0);

  await openRoutine(page, "Write the numbers");
  await onSwitch(page).click();
  await expect(page.getByText("Couldn’t change the routine")).toBeVisible();
  await page.reload();
  await expect(onSwitch(page)).toHaveAttribute("aria-checked", "true");

  expect(await float.reader.status("POST", routines, { title: "Not mine to make" })).toBe(403);
  expect(await float.reader.status("PATCH", `/api/routines/${id}`, { status: "paused" })).toBe(403);
  expect(await float.reader.status("POST", `/api/routines/${id}/run`, {})).toBe(403);
  expect(await float.reader.status("POST", `/api/routines/${id}/triggers`, DAILY)).toBe(403);
});

test("long names on a narrow screen with large letters stay readable and in reach", async ({ float, playwright }) => {
  const first = await agentFor(float);
  const agent = await float.admin.ok<{ id: string }>("POST", `/api/companies/${float.company.id}/agents`, {
    name: "Numbers and bookkeeping agent of the northern shop", adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", "process.exit(0)"] },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } }, reportsTo: first.id,
  });
  const long = "Jahresabschlussvorbereitung: the numbers of the day and of the whole past week for every one of the three shops";
  const id = await routineFor(float, long, agent.id, { kind: "schedule", cronExpression: "0 6 * * *", timezone: "America/Argentina/Buenos_Aires" });
  await float.owner.ok("POST", `/api/routines/${id}/triggers`, { kind: "webhook", label: "Online shop of the northern branch" });
  const draft = await routineFor(float, "Thank a customer", null);
  const called = await routineFor(float, "Import the orders", agent.id, { kind: "api" });
  const asks = await routineFor(float, "Check a shop", agent.id, undefined, {
    description: "Check {{shop}} in {{place}}.", variables: [
      { name: "shop", label: "Jahresabschlussvorbereitungsstellenverzeichnis to check", type: "text", defaultValue: "City hall", required: false },
      { name: "place", label: "Shop", type: "text", defaultValue: "the old market square", required: false },
    ],
  });
  // A browser whose owner set the smallest letters to 32 px, signed in as the member.
  const signedIn = await float.member.open("/routines");
  const phone = test.info().project.name === "phone";
  const browser = await playwright.chromium.launch({ args: ["--blink-settings=minimumFontSize=32"], channel: test.info().project.use.channel });
  try {
    const context = await browser.newContext({
      baseURL: test.info().project.use.baseURL, storageState: await signedIn.context().storageState(),
      viewport: phone ? { width: 320, height: 568 } : { width: 900, height: 800 }, hasTouch: phone, isMobile: phone,
    });
    const page = await context.newPage();
    await page.goto(float.url("/routines"));
    await expect(rowFor(page, "Thank a customer")).toBeVisible({ timeout: 45_000 });
    expect(await outOfSight(page)).toEqual([]);
    expect(await outOfReach(page)).toEqual([]);
    expect(await crampedLines(page)).toEqual([]);
    // No title is squeezed to a few letters beside a state.
    for (const title of await main(page).locator(".fl-routine .fl-row-main b").all()) {
      expect((await title.boundingBox())!.width).toBeGreaterThanOrEqual(100);
      // On a phone a long word breaks over the two lines instead of ending in dots after a few letters.
      if (phone) expect(await title.evaluate((e) => e.scrollWidth - e.clientWidth)).toBeLessThanOrEqual(1);
    }
    await picture(page, "large-letters-list");

    await page.goto(float.url(`/routines/${draft}`));
    await expect(main(page).getByRole("button", { name: "Choose an agent" })).toBeVisible();
    await expect(onSwitch(page)).toBeDisabled();
    // The page's own buttons stand clear of what floats at the top of a phone, before anybody scrolls.
    if (phone) {
      const above = await page.locator(".fl-where").evaluate((e) => e.getBoundingClientRect().bottom);
      const edit = (await main(page).getByRole("button", { name: "Edit routine" }).boundingBox())!;
      expect(edit.y).toBeGreaterThanOrEqual(above);
      // And the title follows right below them: the room is left once, not twice.
      expect((await heading(page, "Thank a customer").boundingBox())!.y - edit.y - edit.height).toBeLessThanOrEqual(44);
    }
    expect(await outOfSight(page)).toEqual([]);
    expect(await outOfReach(page)).toEqual([]);
    expect(await crampedLines(page)).toEqual([]);
    await page.goto(float.url(`/routines/${id}`));
    await expect(main(page).getByRole("button", { name: /Change schedule/ })).toBeVisible();
    expect(await outOfSight(page)).toEqual([]);
    expect(await outOfReach(page)).toEqual([]);
    expect(await crampedLines(page)).toEqual([]);
    await picture(page, "large-letters-one");
    const webhookName = main(page).getByRole("button", { name: /^Open Webhook/ }).locator("span").first();
    expect((await webhookName.boundingBox())!.width).toBeGreaterThanOrEqual(150);

    await main(page).getByRole("button", { name: /Change schedule/ }).click();
    await expect(page.getByRole("button", { name: "Save schedule" })).toBeVisible();
    await expect.poll(() => outOfSight(page)).toEqual([]);
    await expect.poll(() => outOfReach(page)).toEqual([]);
    await picture(page, "large-letters-schedule");
    await page.keyboard.press("Escape");

    await page.getByRole("button", { name: "More routine actions" }).locator("xpath=following-sibling::button[1]").click();
    await expect(page.getByRole("dialog").getByRole("button", { name: "Run routine" })).toBeVisible();
    await expect.poll(() => outOfSight(page)).toEqual([]);
    await expect.poll(() => outOfReach(page)).toEqual([]);
    await picture(page, "large-letters-run");
    await page.keyboard.press("Escape");

    await main(page).getByRole("button", { name: /^Open Webhook/ }).click();
    await expect(page.getByRole("dialog").getByText("Webhook URL")).toBeVisible();
    await expect.poll(() => outOfSight(page)).toEqual([]);
    await expect.poll(() => outOfReach(page)).toEqual([]);
    // What the webhook says about itself keeps a readable width beside its button.
    expect((await page.getByRole("dialog").getByRole("status").getByText("Ready", { exact: true }).boundingBox())!.width).toBeGreaterThanOrEqual(150);
    await picture(page, "large-letters-webhook");
    await page.keyboard.press("Escape");

    await page.getByRole("button", { name: "Edit routine" }).click();
    await expect(page.getByRole("dialog").getByRole("button", { name: "Remove schedule" })).toBeVisible();
    await expect.poll(() => outOfSight(page)).toEqual([]);
    await expect.poll(() => outOfReach(page)).toEqual([]);
    // What was chosen can be read: no chosen value is cut off.
    const cut = () => page.getByRole("dialog").locator('[data-slot="select-value"]').evaluateAll((values) =>
      values.filter((value) => value.scrollWidth > value.clientWidth + 1 || value.getBoundingClientRect().right > value.closest("button")!.querySelector(":scope > svg")!.getBoundingClientRect().left + 1
        || value.closest("button")!.scrollWidth > value.closest("button")!.clientWidth + 1
        || value.scrollHeight > value.clientHeight + parseFloat(getComputedStyle(value).fontSize) / 2).map((value) => value.textContent));
    await expect.poll(cut).toEqual([]);
    // Nor is a chosen name cut to dots.
    const dotted = () => page.getByRole("dialog").locator("button .truncate").evaluateAll((names) => names.filter((name) => name.scrollWidth > name.clientWidth + 1).map((name) => name.textContent));
    await expect.poll(dotted).toEqual([]);
    // Nor is a chosen word broken in two.
    const broken = () => page.getByRole("dialog").locator('[data-slot="select-value"]').evaluateAll((values) =>
      values.filter((value) => !/[\s\/]/.test(value.textContent ?? "") && value.getBoundingClientRect().height > 2 * parseFloat(getComputedStyle(value).fontSize)).map((value) => value.textContent));
    await expect.poll(broken).toEqual([]);
    // A time zone's long name is not stacked a letter or two to a line.
    expect((await page.getByRole("dialog").getByRole("combobox", { name: "Time zone" }).boundingBox())!.width).toBeGreaterThanOrEqual(150);
    await picture(page, "large-letters-edit");
    await page.getByRole("dialog").getByRole("combobox", { name: "Time zone" }).scrollIntoViewIfNeeded();
    await picture(page, "large-letters-zone");

    await page.goto(float.url(`/routines/${called}`));
    if (phone) await page.setViewportSize({ width: 320, height: 420 });
    // With its row in the middle there is room for the whole of it neither above nor below.
    await main(page).getByRole("button", { name: "Change API" }).evaluate((e) => e.scrollIntoView({ block: "center" }));
    await main(page).getByRole("button", { name: "Change API" }).click();
    await expect(page.getByRole("dialog").getByRole("button", { name: "Pause" })).toBeVisible();
    await expect.poll(() => outOfSight(page)).toEqual([]);
    await expect.poll(() => outOfReach(page)).toEqual([]);
    // Its words can be brought on screen too, not only its buttons.
    const words = page.getByRole("dialog").locator("p").first();
    await words.evaluate((e) => e.scrollIntoView({ block: "start" }));
    expect((await words.boundingBox())!.y, "the first line of the explanation is on the screen").toBeGreaterThanOrEqual(0);
    await picture(page, "large-letters-api");
    await page.keyboard.press("Escape");
    if (phone) await page.setViewportSize({ width: 320, height: 568 });

    await page.goto(float.url(`/routines/${asks}`));
    await expect(main(page).getByRole("heading", { level: 2, name: "About" })).toBeVisible();
    await main(page).getByText("Usually City hall", { exact: true }).scrollIntoViewIfNeeded();
    expect(await outOfSight(page)).toEqual([]);
    await valueReadable(page, "Usually City hall");
    await picture(page, "large-letters-about");
    // At every width, a name that nearly fills its line leaves the value the next line, not a sliver.
    const size = page.viewportSize()!;
    for (const width of phone ? [320, 340, 360, 375, 390] : [size.width]) {
      await page.setViewportSize({ width, height: size.height });
      await valueReadable(page, "Usually the old market square");
    }
    await page.setViewportSize(size);

    await page.goto(float.url("/routines?filters=1&q=shop"));
    await expect(main(page).locator(".fl-narrowed")).toBeVisible();
    expect(await outOfSight(page)).toEqual([]);
    expect(await outOfReach(page)).toEqual([]);
    await picture(page, "large-letters-narrowed");
    await context.close();
  } finally {
    await browser.close();
  }
});
