import { expect, test, type APIRequestContext, type APIResponse, type Page } from "@playwright/test";

/**
 * A task opens at its conversation under one thin card with the title. A click opens title and text
 * over the whole page; the button, Escape and the browser's back return to the same spot, and only
 * then does the server get the new text. A change somebody else made meanwhile is never overwritten.
 */
test.describe.configure({ timeout: 120_000 });
test.use({ actionTimeout: 15_000 });

async function json(response: APIResponse) {
  expect(response.ok(), `${response.url()}: ${response.status()} ${await response.text()}`).toBe(true);
  return response.json();
}

// Longer than the 200 characters the change receipt keeps, so the record shows whether it was cut.
const ORIGINAL = `The first paragraph of the task, as it was written. ${"It says what the page is for. ".repeat(10).trim()}\n\n- one\n- two`;

async function fixture(request: APIRequestContext) {
  const company = await json(await request.post("/api/companies", { data: { name: `Title card ${Date.now()}` } }));
  const issue = await json(await request.post(`/api/companies/${company.id}/issues`, {
    data: { title: "New home page, first version", description: ORIGINAL, status: "backlog" },
  }));
  for (let index = 1; index <= 30; index += 1) {
    await json(await request.post(`/api/issues/${issue.id}/comments`, {
      data: { body: `Message ${index}. ` + "What was tried, what it showed and what comes next.\n\n".repeat(12) },
    }));
  }
  const announcement = await json(await request.get("/api/announcements/current"));
  if (announcement) await request.post(`/api/announcements/${announcement.id}/dismiss`, { data: { companyId: company.id } });
  const stored = async () => json(await request.get(`/api/issues/${issue.id}`)) as Promise<{ title: string; description: string }>;
  return { company, issue, stored, route: `/${company.issuePrefix}/issues/${issue.identifier}` };
}

const scroller = (page: Page) => page.getByTestId("task-chat-thread").getByTestId("task-chat-scroller");
const card = (page: Page) => page.getByTestId("issue-detail-header");
const textPage = (page: Page) => page.getByRole("dialog", { name: "Task title and text" });
const editor = (page: Page) => textPage(page).locator('[contenteditable="true"]');

/** Scroll to the middle of the conversation and name the message at the top of what is read. */
async function readMiddle(page: Page) {
  await expect(page.getByText("Message 30. ", { exact: false }).first()).toBeVisible({ timeout: 30_000 });
  return scroller(page).evaluate(async (element) => {
    const frame = () => new Promise((resolve) => requestAnimationFrame(() => resolve(null)));
    element.scrollTop = Math.round((element.scrollHeight - element.clientHeight) / 2);
    element.dispatchEvent(new WheelEvent("wheel", { deltaY: -1, bubbles: true }));
    await frame();
    await frame();
    const top = element.getBoundingClientRect().top + 120;
    const message = [...element.querySelectorAll('[id^="comment-"]')].find((node) => node.getBoundingClientRect().top >= top)!;
    return { id: message.id, y: message.getBoundingClientRect().top };
  });
}

async function expectSameSpot(page: Page, spot: { id: string; y: number }) {
  await expect(textPage(page)).toHaveCount(0);
  await expect.poll(async () => Math.abs((await page.locator(`[id="${spot.id}"]`).boundingBox())!.y - spot.y)).toBeLessThanOrEqual(2);
}

/** A click where the person clicks. A locator click first scrolls, which moves a conversation under a pinned line. */
async function openPage(page: Page, title: string) {
  const line = card(page).getByRole("button", { name: title, exact: true });
  await expect(line).toBeInViewport();
  const box = (await line.boundingBox())!;
  await page.mouse.click(box.x + box.width / 2, box.y + box.height / 2);
  await expect(textPage(page)).toBeVisible();
  await expect(editor(page)).toBeVisible();
}

async function addLine(page: Page, line: string) {
  await editor(page).getByText("The first paragraph of the task", { exact: false }).click();
  await page.keyboard.press("End");
  await page.keyboard.type(` ${line}`);
  await expect(textPage(page).getByTestId("task-text-status")).toHaveText("Saved in this browser");
}

for (const phone of [false, true]) {
  test(`title and text open over the whole page and come back to the same spot (${phone ? "phone" : "desktop"})`, async ({ page, request }) => {
    await page.setViewportSize(phone ? { width: 390, height: 844 } : { width: 1280, height: 900 });
    const data = await fixture(request);
    let writes = 0;
    page.on("request", (sent) => {
      if (sent.method() === "PATCH" && new URL(sent.url()).pathname.startsWith("/api/issues/")) writes += 1;
    });
    try {
      await page.goto(data.route);
      await expect(card(page).getByRole("heading", { name: data.issue.title, exact: true })).toBeVisible({ timeout: 30_000 });
      // One thin line: the text of the task is not on the conversation page at all.
      expect((await page.getByTestId("task-title-card").boundingBox())!.height).toBeLessThanOrEqual(phone ? 44 : 40);
      await expect(page.getByText("The first paragraph of the task", { exact: false })).toHaveCount(0);
      const spot = await readMiddle(page);
      const address = page.url();

      // Looking without typing changes nothing.
      await openPage(page, data.issue.title);
      await textPage(page).getByRole("button", { name: "Back to task" }).click();
      await expectSameSpot(page, spot);
      expect(writes).toBe(0);

      // The button at the top left. A message arriving meanwhile does not move the conversation.
      await openPage(page, data.issue.title);
      expect(page.url()).toBe(address);
      const box = (await textPage(page).boundingBox())!;
      expect([box.x, box.y, box.width, box.height]).toEqual([0, 0, phone ? 390 : 1280, phone ? 844 : 900]);
      await addLine(page, "Added and closed with the button.");
      await json(await request.post(`/api/issues/${data.issue.id}/comments`, { data: { body: "A message that arrives while he writes." } }));
      expect((await data.stored()).description).toBe(ORIGINAL);
      expect(writes).toBe(0);
      // A normal save never shows the card's "Draft" mark, not even for a moment.
      await page.evaluate(() => {
        const seen = window as unknown as { sawDraft: boolean };
        seen.sawDraft = false;
        new MutationObserver((records) => {
          if (!document.querySelector('[role="dialog"]') && records.some((record) => [...record.addedNodes].some((node) => node.textContent === "Draft"))) seen.sawDraft = true;
        }).observe(document.querySelector('[data-testid="task-title-card"]')!.parentElement!, { subtree: true, childList: true });
      });
      await textPage(page).getByRole("button", { name: "Back to task" }).click();
      await expect.poll(async () => (await data.stored()).description).toContain("Added and closed with the button.");
      // The record keeps the replaced text whole.
      const activity = await json(await request.get(`/api/issues/${data.issue.id}/activity`)) as Array<{ action: string; details?: { _previous?: { description?: string } } }>;
      expect(activity.find((entry) => entry.action === "issue.updated" && entry.details?._previous?.description !== undefined)?.details?._previous?.description).toBe(ORIGINAL);
      await expect(page.getByText("A message that arrives while he writes.")).toHaveCount(1);
      await expectSameSpot(page, spot);
      await expect(card(page).getByText("Draft", { exact: true })).toHaveCount(0);
      expect(await page.evaluate(() => (window as unknown as { sawDraft: boolean }).sawDraft)).toBe(false);

      // Escape. The title is saved the same way.
      await openPage(page, data.issue.title);
      await textPage(page).getByRole("textbox", { name: "Task title" }).fill("New home page, second version");
      expect((await data.stored()).title).toBe(data.issue.title);
      await page.keyboard.press("Escape");
      await expect.poll(async () => (await data.stored()).title).toBe("New home page, second version");
      await expectSameSpot(page, spot);

      // The browser's or phone's back.
      await openPage(page, "New home page, second version");
      await addLine(page, "Added and closed with back.");
      await page.goBack();
      await expect.poll(async () => (await data.stored()).description).toContain("Added and closed with back.");
      await expectSameSpot(page, spot);
      expect(page.url()).toBe(address);

      // Somebody else changes the text while he writes: theirs stays on the server, his stays here.
      await openPage(page, "New home page, second version");
      await addLine(page, "His own words.");
      const theirs = "The first paragraph of the task, rewritten by somebody else.";
      await json(await request.fetch(`/api/issues/${data.issue.id}`, { method: "PATCH", data: { description: theirs } }));
      await page.keyboard.press("Escape");
      await expectSameSpot(page, spot);
      await expect(card(page).getByText("Draft", { exact: true })).toBeVisible();
      expect((await data.stored()).description).toBe(theirs);
      // He is told why. On a phone the notice lies over the card.
      for (const notice of await page.getByRole("button", { name: "Dismiss notification" }).all()) await notice.click();
      await expect(page.getByRole("button", { name: "Dismiss notification" })).toHaveCount(0);
      await openPage(page, "New home page, second version");
      const conflict = textPage(page).getByTestId("task-text-conflict");
      await expect(conflict).toContainText("Out of date");
      await expect(conflict.getByTestId("task-text-remote")).toContainText("rewritten by somebody else");
      await expect(editor(page)).toContainText("His own words.");
      await conflict.getByRole("button", { name: "Overwrite remote" }).click();
      await expect.poll(async () => (await data.stored()).description).toContain("His own words.");
      await expect(conflict).toHaveCount(0);
      await page.keyboard.press("Escape");
      await expect(card(page).getByText("Draft", { exact: true })).toHaveCount(0);
    } finally {
      await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
    }
  });
}
