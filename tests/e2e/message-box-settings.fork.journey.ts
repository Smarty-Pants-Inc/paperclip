import { expect, test, type Page } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

// Ours. A server can leave Plan mode, and the names of skills and routines behind "/", out of its message boxes, so that
// nobody has to build a page of his own for it. Taken back, everything is as before.
const GENERAL = "/api/instance/settings/general";
const ROUTINE = "Weekly look at the numbers";
test.setTimeout(300_000);

const box = (page: Page) => page.getByTestId("task-chat-composer-input").last().locator('[contenteditable="true"]').first();
const names = (page: Page) => page.getByTestId("mention-autocomplete-menu");

/** What the add menu and "/" offer in the task that is open. */
async function offered(page: Page) {
  await page.getByTestId("task-chat-composer-add").last().click();
  await expect(page.getByTestId("composer-add-ask")).toBeVisible();
  const planInMenu = await page.getByTestId("composer-add-plan").count();
  await page.keyboard.press("Escape");
  await expect(page.getByTestId("composer-add-ask")).toHaveCount(0);
  await box(page).click();
  await page.keyboard.type("/");
  await expect(names(page)).toContainText("/goal", { timeout: 20_000 });
  // The names come after the page's own actions: give them the time they need where they are listed.
  if (planInMenu) await expect(names(page)).toContainText(ROUTINE, { timeout: 20_000 });
  const listed = await names(page).innerText();
  await page.keyboard.press("Escape");
  await page.keyboard.press("Backspace");
  await expect(names(page)).toHaveCount(0);
  return { planInMenu: planInMenu > 0, planBehindSlash: listed.includes("/plan"), routineBehindSlash: listed.includes(ROUTINE) };
}

test("a server can leave Plan mode and the names behind '/' out of its message boxes", async ({ browser, request }, testInfo) => {
  const f = await setup(request);
  const task = async (workMode: string) => json(await request.post(`/api/companies/${f.company.id}/issues`, {
    data: { title: `A task in ${workMode}`, status: "backlog", assigneeAgentId: f.agent.id, workMode },
  }));
  // Each time in a new browser: this server signs nobody in, so a page keeps the settings it has read for half a minute.
  // A server with accounts sends them with the session, at every load of the page.
  const open = async (id: string) => {
    const page = await (await browser.newContext()).newPage();
    await page.goto(`/${f.company.issuePrefix}/issues/${id}`);
    await expect(box(page)).toBeVisible({ timeout: 60_000 });
    await expect(page.getByTestId("task-chat-composer-add").last()).toBeVisible();
    return page;
  };
  try {
    await json(await request.post(`/api/companies/${f.company.id}/routines`, { data: { title: ROUTINE, assigneeAgentId: f.agent.id } }));
    const [plain, planned] = [await task("standard"), await task("planning")];

    let page = await open(plain.identifier);
    expect(await offered(page), "nothing set: everything is offered").toEqual({ planInMenu: true, planBehindSlash: true, routineBehindSlash: true });

    await json(await request.patch(GENERAL, { data: { planModeHidden: true, skillCommandsHidden: true } }));
    page = await open(plain.identifier);
    expect.soft(await offered(page), "both left out").toEqual({ planInMenu: false, planBehindSlash: false, routineBehindSlash: false });
    await page.screenshot({ path: testInfo.outputPath("left-out.png") });

    // The keys go from Auto to Ask and back, never through Plan.
    await box(page).click();
    const mode = () => page.getByTestId("task-chat-composer-actions").last();
    await page.keyboard.press("ControlOrMeta+Period");
    await expect.soft(mode()).toContainText("Ask mode");
    await page.keyboard.press("ControlOrMeta+Period");
    await expect.soft(mode()).not.toContainText(/Ask mode|Plan mode/);

    // "/plan ..." written by hand is an ordinary message.
    await box(page).fill("/plan the week");
    await page.getByTestId("task-chat-composer-send").last().click();
    await expect.poll(async () => (await json(await request.get(`/api/issues/${plain.id}/comments`))).map((row: { body: string }) => row.body),
      { timeout: 30_000 }).toContain("/plan the week");
    expect.soft((await json(await request.get(`/api/issues/${plain.id}`))).workMode, "and the task stays in Auto mode").toBe("standard");

    // A task that is in Plan mode already takes the next message in Auto mode.
    page = await open(planned.identifier);
    await expect.soft(mode()).not.toContainText("Plan mode");
    await box(page).fill("Go on");
    await page.getByTestId("task-chat-composer-send").last().click();
    await expect.poll(async () => (await json(await request.get(`/api/issues/${planned.id}`))).workMode, { timeout: 30_000 }).toBe("standard");

    await json(await request.patch(GENERAL, { data: { planModeHidden: false, skillCommandsHidden: false } }));
    page = await open(plain.identifier);
    expect(await offered(page), "taken back").toEqual({ planInMenu: true, planBehindSlash: true, routineBehindSlash: true });
  } finally {
    await request.patch(GENERAL, { data: { planModeHidden: false, skillCommandsHidden: false } });
    await f.restore();
  }
});
