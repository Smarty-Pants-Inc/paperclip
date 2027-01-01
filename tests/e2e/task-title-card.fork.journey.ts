import http from "node:http";
import { expect, test, type APIRequestContext, type APIResponse, type Page } from "@playwright/test";

/**
 * A task opens at its conversation under one thin card with the title. A click opens title and text
 * over the whole page; the button, Escape and the browser's back return to the same spot, and only
 * then does the server get the new text. A change somebody else made meanwhile is never overwritten.
 */
test.describe.configure({ timeout: 120_000 });
// Let Chrome keep the page for Back, as it does outside Playwright.
test.use({ actionTimeout: 15_000, launchOptions: { args: ["--host-resolver-rules=MAP paperclip.test 127.0.0.1"], ignoreDefaultArgs: ["--disable-back-forward-cache"] } });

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

/** The editor learns of a moved caret from an event after the key, so two frames pass before the next key. */
async function caretToStart(page: Page) {
  await editor(page).click();
  await page.keyboard.press("Control+Home");
  await page.evaluate(async () => {
    for (let frame = 0; frame < 2; frame += 1) await new Promise((resolve) => requestAnimationFrame(resolve));
  });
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

test("a second tab that only reads leaves the first tab's unsent text alone", async ({ context, page, request }) => {
  const data = await fixture(request);
  const open = async (tab: Page) => {
    await tab.goto(data.route);
    await expect(card(tab).getByRole("heading", { name: data.issue.title, exact: true })).toBeVisible({ timeout: 30_000 });
  };
  try {
    // Open before anything is typed, so this tab holds no draft of its own.
    const second = await context.newPage();
    await open(second);
    await open(page);
    await openPage(page, data.issue.title);
    await addLine(page, "Typed in the first tab.");
    await expect.poll(() => second.evaluate(() => Object.keys(localStorage).some((key) => key.includes("inline-draft")))).toBe(true);

    await second.bringToFront();
    await openPage(second, data.issue.title);
    await textPage(second).getByRole("button", { name: "Back to task" }).click();
    await expect(textPage(second)).toHaveCount(0);

    // The first tab crashes without a word, so the copy in the browser is all that is left.
    const devtools = await context.newCDPSession(page);
    const crashed = page.waitForEvent("crash");
    devtools.send("Page.crash").catch(() => {});
    await crashed;
    expect((await data.stored()).description).toBe(ORIGINAL);

    await open(await context.newPage());
    await expect.poll(async () => (await data.stored()).description).toContain("Typed in the first tab.");
  } finally {
    await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
  }
});

test("Back after a closing save shows the confirmed title before the next read", async ({ page, context, request }) => {
  const data = await fixture(request);
  const saved = "Title saved on the way out";
  try {
    await page.goto(data.route);
    await openPage(page, data.issue.title);
    await textPage(page).getByRole("textbox", { name: "Task title" }).fill(saved);
    await page.evaluate(() => window.addEventListener("pageshow", event => {
      if (event.persisted) document.documentElement.dataset.returned = "yes";
    }));
    await page.goto("/favicon.svg");
    await expect.poll(async () => (await data.stored()).title).toBe(saved);

    // Only the response to the closing write can supply the new title.
    await context.setOffline(true);
    await page.goBack({ waitUntil: "commit" });
    // The browser decides whether it keeps a page for Back, and can drop it while we go offline. Then it loads the
    // task anew, which needs the connection.
    const kept = await (await page.waitForFunction(() => document.documentElement.dataset.returned
      ?? performance.getEntriesByType("navigation").map(entry => (entry as PerformanceNavigationTiming).type).find(type => type !== "navigate"))).jsonValue();
    if (kept === "yes") await expect(textPage(page).getByTestId("task-text-status")).toHaveText("Saved");
    else {
      await context.setOffline(false);
      await page.reload();
      // Until then the page can show this browser's own draft, not the title the server has.
      await expect.poll(() => keptCopies(page, data.issue.id)).toBe(0);
    }
    await expect(titleBox(page)).toHaveValue(saved);
    await page.keyboard.press("Escape");
    await expect(textPage(page)).toHaveCount(0);
    await expect(card(page).getByRole("heading")).toHaveText(saved);
  } finally {
    await context.setOffline(false);
    await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
  }
});

test("a sentence taken out again while offline does not come back with the connection", async ({ page, context, request }) => {
  const data = await fixture(request);
  const sentence = "Added and taken out offline. ";
  const message = "Sent while offline, after that.";
  const back = async () => {
    await page.keyboard.press("Escape");
    await expect(textPage(page)).toHaveCount(0);
  };
  try {
    await page.goto(data.route);
    await expect(page.getByText("Message 30. ", { exact: false }).first()).toBeVisible({ timeout: 30_000 });
    await openPage(page, data.issue.title);
    await context.setOffline(true);
    await caretToStart(page);
    await page.keyboard.type(sentence);
    await expect(textPage(page).getByTestId("task-text-status")).toHaveText("Saved in this browser");
    await back();

    // The save waits for the connection. Then the sentence goes again, and with it the copy in the browser.
    await openPage(page, data.issue.title);
    await expect(editor(page)).toContainText(sentence);
    await expect(textPage(page).getByTestId("task-text-status")).toHaveText("Will save when reconnected");
    await caretToStart(page);
    for (const _ of sentence) await page.keyboard.press("Delete");
    await expect(editor(page)).not.toContainText(sentence.trim());
    await expect.poll(() => page.evaluate(() => Object.keys(localStorage).some((key) => key.includes("inline-draft")))).toBe(false);
    await back();
    await page.getByTestId("task-chat-composer-input").locator('[contenteditable="true"]').fill(message);
    await page.getByTestId("task-chat-composer-send").click();
    await expect(page.getByText(message, { exact: true }).first()).toBeVisible();

    // The message waited for the same connection as the save did, so its arrival shows that waiting work went out.
    await context.setOffline(false);
    await expect.poll(async () => (await json(await request.get(`/api/issues/${data.issue.id}/comments`)) as Array<{ body: string }>)
      .filter((comment) => comment.body === message).length, { timeout: 30_000 }).toBe(1);
    // Changes to one task go out in turn, so a title that arrives now has every earlier one before it.
    await openPage(page, data.issue.title);
    await textPage(page).getByRole("textbox", { name: "Task title" }).fill("Title changed after the outage");
    await back();
    await expect.poll(async () => (await data.stored()).title).toBe("Title changed after the outage");
    expect((await data.stored()).description).toBe(ORIGINAL);
  } finally {
    await context.setOffline(false);
    await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
  }
});

test("Back, undo, Back and a third title survive switching to Tasks with the first write still out", async ({ page, request }) => {
  const data = await fixture(request);
  const path = `/api/issues/${data.issue.id}`;
  await json(await request.fetch(path, { method: "PATCH", data: { title: "Agenda" } }));
  let release!: () => void;
  const gate = new Promise<void>(resolve => { release = resolve; });
  const writes: string[] = [];
  try {
    await page.goto(data.route);
    await expect(card(page).getByRole("heading")).toHaveText("Agenda", { timeout: 30_000 });
    await page.route(`**${path}`, async route => {
      const sent = route.request();
      if (sent.method() === "PATCH" && sent.postDataJSON().title) {
        writes.push(sent.postDataJSON().title);
        if (writes.length === 1) await gate;
      }
      await route.continue();
    });

    for (const title of ["Agenda for review", "Agenda", "Final agenda"]) {
      await card(page).getByRole("button", { name: "Open title and text" }).click();
      await textPage(page).getByRole("textbox", { name: "Task title" }).fill(title);
      expect.soft(await textPage(page).getByTestId("task-text-conflict").count()).toBe(0);
      await textPage(page).getByRole("button", { name: "Back to task" }).click();
      await expect(textPage(page)).toHaveCount(0);
      await expect.poll(() => writes).toEqual(["Agenda for review"]);
    }
    await page.getByLabel("Workspace navigation").getByRole("link", { name: "Tasks", exact: true }).click();
    await expect(card(page)).toHaveCount(0);
    release();
    await expect.poll(async () => (await data.stored()).title).toBe("Final agenda");
    expect(writes).toEqual(["Agenda for review", "Final agenda"]);
    await expect.poll(() => page.evaluate(id => Object.keys(localStorage).filter(key => key.endsWith(`:issue:${id}:title`)), data.issue.id)).toEqual([]);
  } finally {
    release();
    await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
  }
});

function gate() {
  let release!: () => void;
  const wait = new Promise<void>(resolve => { release = resolve; });
  return { wait, release };
}

const titleBox = (page: Page) => textPage(page).getByRole("textbox", { name: "Task title" });
const conflict = (page: Page) => textPage(page).getByTestId("task-text-conflict");
async function backToTask(page: Page) {
  await textPage(page).getByRole("button", { name: "Back to task" }).click();
  await expect(textPage(page)).toHaveCount(0);
}

// Keep the first real answer until the person has returned to the editor.
async function holdFirstAnswer(page: Page, path: string, title: string) {
  const held = gate();
  const answer = gate();
  const writes: Record<string, string>[] = [];
  await page.route(`**${path}`, async route => {
    if (route.request().method() !== "PATCH") return route.continue();
    writes.push(route.request().postDataJSON());
    if (writes.length !== 1) return route.continue();
    const response = await route.fetch();
    expect(response.status()).toBe(200);
    held.release();
    await answer.wait;
    await route.fulfill({ response });
  });
  await openPage(page, title);
  await titleBox(page).fill("First");
  await backToTask(page);
  await held.wait;
  await card(page).getByRole("button", { name: "Open title and text" }).click();
  await expect(titleBox(page)).toHaveValue("First");
  const delivered = page.waitForResponse(r => new URL(r.url()).pathname === path && r.request().method() === "PATCH");
  return { writes, release: answer.release, delivered };
}

test.describe("delayed answers", () => {
  // Route the real request in the page, not through a service worker.
  test.use({ serviceWorkers: "block" });

  test("a save answer leaves an emptied title empty while its replacement is being typed", async ({ page, request }) => {
    const data = await fixture(request);
    try {
      await page.goto(data.route);
      const first = await holdFirstAnswer(page, `/api/issues/${data.issue.id}`, data.issue.title);
      await titleBox(page).fill("");
      first.release();
      await first.delivered;
      await expect.poll(() => page.evaluate(id => Object.entries(localStorage).some(([key, value]) =>
        key.endsWith(`:issue:${id}:title`) && JSON.parse(value).inFlight !== undefined), data.issue.id)).toBe(false);
      expect.soft(await titleBox(page).inputValue()).toBe("");
      await page.keyboard.type("Second");
      await backToTask(page);
      await expect.poll(async () => (await data.stored()).title).toBe("Second");
    } finally {
      await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
    }
  });

  test("an emptied title keeps the last title, also while its save is still out", async ({ page, request }) => {
    const data = await fixture(request);
    try {
      await page.goto(data.route);
      const first = await holdFirstAnswer(page, `/api/issues/${data.issue.id}`, data.issue.title);
      await titleBox(page).fill("");
      await backToTask(page);
      await expect(card(page).getByRole("heading")).toHaveText("First");
      first.release();
      await first.delivered;
      await expect.poll(() => page.evaluate(id => Object.keys(localStorage).filter(key => key.endsWith(`:issue:${id}:title`)), data.issue.id)).toEqual([]);
      await expect(card(page).getByRole("heading")).toHaveText("First");
      expect((await data.stored()).title).toBe("First");
      expect(first.writes).toHaveLength(1);
    } finally {
      await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
    }
  });

  for (const typed of [false, true]) {
    test(`a colleague's later title outlives the answer to one's own save${typed ? ", with more typed since" : ""}`, async ({ page, request }) => {
      const data = await fixture(request);
      const path = `/api/issues/${data.issue.id}`;
      const crumb = page.getByRole("navigation", { name: "breadcrumb" });
      try {
        await page.goto(data.route);
        const first = await holdFirstAnswer(page, path, data.issue.title);
        if (typed) await titleBox(page).fill("Second");
        else await backToTask(page);
        await json(await request.fetch(path, { method: "PATCH", data: { title: "Colleague" } }));
        if (typed) await expect(conflict(page)).toBeVisible();
        else await expect(crumb.getByText("Colleague", { exact: true })).toBeVisible();
        first.release();
        await first.delivered;
        await expect.poll(() => page.evaluate(id => Object.entries(localStorage).some(([key, value]) =>
          key.endsWith(`:issue:${id}:title`) && JSON.parse(value).inFlight !== undefined), data.issue.id)).toBe(false);
        if (typed) {
          await expect(conflict(page)).toContainText("Colleague");
          await expect(titleBox(page)).toHaveValue("Second");
          await backToTask(page);
        } else {
          await expect(card(page).getByRole("heading")).toHaveText("Colleague");
          await openPage(page, "Colleague");
          await expect(titleBox(page)).toHaveValue("Colleague");
          await expect(conflict(page)).toHaveCount(0);
        }
        expect((await data.stored()).title).toBe("Colleague");
        expect(first.writes).toHaveLength(1);
      } finally {
        await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
      }
    });
  }

  test("a title that arrives while a refused save is checked is the one to choose from", async ({ page, request }) => {
    const data = await fixture(request);
    const path = `/api/issues/${data.issue.id}`;
    const sent = gate();
    const deliver = gate();
    const read = gate();
    const answer = gate();
    let refused = false;
    let third = false;
    try {
      await page.goto(data.route);
      await page.route(/\/api\/issues\//, async route => {
        const now = route.request();
        if (now.method() === "PATCH") {
          sent.release();
          await deliver.wait;
          const response = await route.fetch();
          expect(response.status()).toBe(409);
          refused = true;
          return route.fulfill({ response });
        }
        // Keep the reads that began before the third title, with their real answers.
        if (now.method() !== "GET" || !now.url().includes("view=core") || !refused || third) return route.continue();
        const response = await route.fetch();
        read.release();
        await answer.wait;
        await route.fulfill({ response }).catch(() => {});
      });
      await openPage(page, data.issue.title);
      await titleBox(page).fill("Mine");
      await backToTask(page);
      await sent.wait;
      await json(await request.fetch(path, { method: "PATCH", data: { title: "Second" } }));
      deliver.release();
      await read.wait;
      third = true;
      await json(await request.fetch(path, { method: "PATCH", data: { title: "Third" } }));
      await expect(page.getByRole("navigation", { name: "breadcrumb" }).getByText("Third", { exact: true })).toBeVisible();
      answer.release();
      await card(page).getByRole("button", { name: "Open title and text" }).click();
      await expect(conflict(page)).toContainText("Third");
      await conflict(page).getByRole("button", { name: "Reload remote" }).click();
      await expect(titleBox(page)).toHaveValue("Third");
      expect((await data.stored()).title).toBe("Third");
    } finally {
      deliver.release();
      answer.release();
      await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
    }
  });

  for (const choice of ["Overwrite remote", "Reload remote"]) {
    test(`a late success cannot undo ${choice}`, async ({ page, request }) => {
      const data = await fixture(request);
      const path = `/api/issues/${data.issue.id}`;
      const refresh = gate();
      try {
        await page.goto(data.route);
        const first = await holdFirstAnswer(page, path, data.issue.title);
        const overwrite = choice === "Overwrite remote";
        try {
          if (!overwrite) await titleBox(page).fill("Second");
          await json(await request.fetch(path, { method: "PATCH", data: { title: "Colleague" } }));
          await conflict(page).getByRole("button", { name: choice }).click();
          await expect(conflict(page)).toHaveCount(0);
          await expect(titleBox(page)).toHaveValue(overwrite ? "First" : "Colleague");
          // Do not let a later refresh hide a stale answer.
          if (!overwrite) await page.route("**/api/**", async route => {
            if (route.request().method() === "GET") await refresh.wait;
            await route.fallback();
          });
        } finally {
          first.release();
        }
        await (await first.delivered).finished();
        const expected = overwrite ? "First" : "Colleague";
        await expect.poll(async () => (await data.stored()).title).toBe(expected);
        await backToTask(page);
        await openPage(page, expected);
        await expect(titleBox(page)).toHaveValue(expected);
        expect(first.writes).toHaveLength(overwrite ? 2 : 1);
        if (overwrite) expect(first.writes[1]).toMatchObject({ title: "First", expectedTitle: "Colleague" });
      } finally {
        refresh.release();
        await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
      }
    });
  }
});

test("overwriting a title conflict leaves an unfinished description in the editor", async ({ page, request }) => {
  const data = await fixture(request);
  const path = `/api/issues/${data.issue.id}`;
  try {
    await page.goto(data.route);
    await openPage(page, data.issue.title);
    await titleBox(page).fill("Keep this");
    await json(await request.fetch(path, { method: "PATCH", data: { title: "Colleague" } }));
    await expect(conflict(page)).toBeVisible();
    await caretToStart(page);
    await page.keyboard.type("Not ready yet. ");
    const sent = page.waitForRequest(r => new URL(r.url()).pathname === path && r.method() === "PATCH");
    await conflict(page).getByRole("button", { name: "Overwrite remote" }).click();
    expect((await sent).postDataJSON()).toEqual({ title: "Keep this", expectedTitle: "Colleague", textSaveId: expect.any(String) });
    await expect.poll(data.stored).toMatchObject({ title: "Keep this", description: ORIGINAL });
    await expect(editor(page)).toContainText("Not ready yet.");
    await backToTask(page);
    await expect.poll(async () => (await data.stored()).description).toContain("Not ready yet.");
  } finally {
    await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
  }
});

test("opening a task recovers unfinished text only after its writing tab is gone", async ({ page, context, request }) => {
  const data = await fixture(request);
  const title = "Still writing in the first tab";
  const writes: string[] = [];
  const paths = [data.issue.id, data.issue.identifier].map(ref => `/api/issues/${ref}`);
  context.on("request", sent => {
    if (sent.method() === "PATCH" && paths.includes(new URL(sent.url()).pathname)) {
      writes.push(sent.postDataJSON().title);
    }
  });
  const settings = gate();
  const task = gate();
  try {
    // Keep the loading header mounted while the other tab writes.
    const reader = await context.newPage();
    await reader.route(/\/api\/instance\/settings\/experimental(\?|$)/, async route => {
      await settings.wait;
      await route.continue();
    });
    await reader.route(/\/api\/issues\//, async route => {
      await task.wait;
      await route.continue();
    });
    await reader.goto(data.route, { waitUntil: "domcontentloaded" });
    await page.goto(data.route);
    await openPage(page, data.issue.title);
    await textPage(page).getByRole("textbox", { name: "Task title" }).fill(title);
    await expect(textPage(page).getByTestId("task-text-status")).toHaveText("Saved in this browser");

    await reader.bringToFront();
    task.release();
    await expect(card(reader).getByRole("heading")).toBeVisible();
    await expect(reader.getByTestId("task-title-card")).toHaveCount(0);
    settings.release();
    await expect(reader.getByTestId("task-chat-history-content")).toBeVisible({ timeout: 30_000 });
    expect(writes).toEqual([]);
    await card(reader).getByRole("button", { name: "Open title and text" }).click();
    await expect(textPage(reader).getByRole("textbox", { name: "Task title" })).toHaveValue(data.issue.title);
    await textPage(reader).getByRole("button", { name: "Back to task" }).click();
    await expect(textPage(reader)).toHaveCount(0);
    expect((await data.stored()).title).toBe(data.issue.title);
    expect(writes).toEqual([]);

    // Crash, not a clean close: only the kept copy can finish this edit.
    const session = await context.newCDPSession(page);
    const crashed = page.waitForEvent("crash");
    session.send("Page.crash").catch(() => {});
    await crashed;
    await reader.reload();
    await expect.poll(async () => (await data.stored()).title).toBe(title);
    await expect.poll(() => reader.evaluate(id => Object.keys(localStorage).filter(key => key.endsWith(`:issue:${id}:title`)), data.issue.id)).toEqual([]);
    expect(writes).toEqual([title]);
  } finally {
    settings.release();
    task.release();
    await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
  }
});

test("a one-line text with a typed \\n is saved once, and a later change by somebody else shows", async ({ page, request }) => {
  const data = await fixture(request);
  const path = `/api/issues/${data.issue.id}`;
  await json(await request.fetch(path, { method: "PATCH", data: { description: "Original notes" } }));
  const kept = () => page.evaluate(id => Object.keys(localStorage).filter(key => key.endsWith(`:issue:${id}:description`)), data.issue.id);
  const writes: string[] = [];
  page.on("request", sent => {
    if (sent.method() === "PATCH" && new URL(sent.url()).pathname === path) writes.push(sent.postDataJSON().description);
  });
  try {
    await page.goto(data.route);
    await openPage(page, data.issue.title);
    await caretToStart(page);
    await page.keyboard.type("Keep it in C:\\new. ");
    await textPage(page).getByRole("button", { name: "Back to task" }).click();
    // The server turns the typed \n of a one-line text into a line break.
    await expect.poll(async () => (await data.stored()).description).toBe("Keep it in C:\new. Original notes");
    await expect.poll(kept).toEqual([]);
    await expect(card(page).getByText("Draft", { exact: true })).toHaveCount(0);

    await openPage(page, data.issue.title);
    await expect(textPage(page).getByTestId("task-text-status")).toHaveText("Saved");
    await textPage(page).getByRole("button", { name: "Back to task" }).click();
    await json(await request.fetch(path, { method: "PATCH", data: { description: "Written by a colleague" } }));
    await page.reload();
    await openPage(page, data.issue.title);
    await expect(editor(page)).toHaveText("Written by a colleague");
    await expect(textPage(page).getByTestId("task-text-conflict")).toHaveCount(0);
    expect(writes).toHaveLength(1);
  } finally {
    await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
  }
});

for (const titles of [["Agenda for review", "Agenda"], ["Agenda for review", "Agenda", "Final agenda"]]) {
  test(`leaving the task and returning before the first answer keeps no old copy (${titles.length} edits)`, async ({ page, request }) => {
    const data = await fixture(request);
    const path = `/api/issues/${data.issue.id}`;
    await json(await request.fetch(path, { method: "PATCH", data: { title: "Agenda" } }));
    let release!: () => void;
    const gate = new Promise<void>(resolve => { release = resolve; });
    let held = false;
    try {
      await page.goto(data.route);
      await expect(card(page).getByRole("heading")).toHaveText("Agenda", { timeout: 30_000 });
      await page.route(`**${path}`, async route => {
        if (route.request().method() === "PATCH" && !held) {
          held = true;
          await gate;
        }
        await route.continue();
      });
      for (const title of titles) {
        await card(page).getByRole("button", { name: "Open title and text" }).click();
        await textPage(page).getByRole("textbox", { name: "Task title" }).fill(title);
        await textPage(page).getByRole("button", { name: "Back to task" }).click();
        await expect(textPage(page)).toHaveCount(0);
        await expect.poll(() => held).toBe(true);
      }
      await page.getByLabel("Workspace navigation").getByRole("link", { name: "Tasks", exact: true }).click();
      await expect(card(page)).toHaveCount(0);
      await page.goBack();
      await expect(card(page).getByRole("heading")).toHaveText(titles.at(-1)!);
      release();
      await expect.poll(async () => ({
        title: (await data.stored()).title,
        kept: await page.evaluate(id => Object.keys(localStorage).filter(key => key.endsWith(`:issue:${id}:title`)), data.issue.id),
      })).toEqual({ title: titles.at(-1), kept: [] });

      await json(await request.fetch(path, { method: "PATCH", data: { title: "Renamed by a colleague" } }));
      await page.reload();
      await expect(card(page).getByRole("heading")).toHaveText("Renamed by a colleague", { timeout: 30_000 });
      await expect(card(page).getByText("Draft", { exact: true })).toHaveCount(0);
    } finally {
      release();
      await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
    }
  });
}

test.describe("one text across views", () => {
  test.use({ serviceWorkers: "block" });

  test("a blank Back keeps the last submitted title, not the first send", async ({ page, request }) => {
    const data = await fixture(request);
    const held = gate();
    const deliver = gate();
    try {
      await page.route(`**/api/issues/${data.issue.id}`, async route => {
        if (route.request().method() === "PATCH") {
          held.release();
          await deliver.wait;
        }
        await route.continue();
      });
      await page.goto(data.route);
      for (const [before, after] of [[data.issue.title, "First"], ["First", "Second"], ["Second", ""]]) {
        await openPage(page, before);
        await titleBox(page).fill(after);
        await backToTask(page);
        await held.wait;
      }
      deliver.release();
      await expect(card(page).getByRole("heading")).toHaveText("Second");
      await expect.poll(async () => (await data.stored()).title).toBe("Second");
      await expect(card(page).getByText("Draft", { exact: true })).toHaveCount(0);
    } finally {
      deliver.release();
      await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
    }
  });

  test("a colleague and an earlier answer leave a focused empty title alone", async ({ page, request }) => {
    const data = await fixture(request);
    const path = `/api/issues/${data.issue.id}`;
    try {
      await page.goto(data.route);
      const first = await holdFirstAnswer(page, path, data.issue.title);
      try {
        await titleBox(page).fill("");
        await json(await request.fetch(path, { method: "PATCH", data: { title: "Colleague" } }));
        await expect(conflict(page)).toBeVisible();
      } finally {
        first.release();
      }
      await (await first.delivered).finished();
      await expect.poll(() => page.evaluate(id => Object.entries(localStorage).some(([key, value]) =>
        key.endsWith(`:issue:${id}:title`) && JSON.parse(value).inFlight !== undefined), data.issue.id)).toBe(false);
      await expect(titleBox(page)).toBeFocused();
      expect(await titleBox(page).inputValue()).toBe("");
      await page.keyboard.type("Second");
      await expect(titleBox(page)).toHaveValue("Second");
      await expect(conflict(page)).toBeVisible();
      await backToTask(page);
      expect((await data.stored()).title).toBe("Colleague");
      expect(first.writes).toHaveLength(1);
    } finally {
      await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
    }
  });

  async function startEarly(page: Page, route: string, settings: ReturnType<typeof gate>) {
    await page.route(/\/api\/instance\/settings\/experimental(\?|$)/, async request => {
      await settings.wait;
      await request.continue();
    });
    await page.goto(route, { waitUntil: "domcontentloaded" });
    await card(page).getByRole("heading").first().click();
    const field = card(page).locator("textarea").first();
    await expect(field).toBeFocused();
    return field;
  }

  test("a reader cannot publish a title still being typed during loading", async ({ page, context, request }) => {
    const data = await fixture(request);
    const settings = gate();
    const writes: string[] = [];
    context.on("request", sent => {
      if (sent.method() === "PATCH" && [data.issue.id, data.issue.identifier].some(ref =>
        new URL(sent.url()).pathname === `/api/issues/${ref}`)) writes.push(sent.postDataJSON().title);
    });
    try {
      const field = await startEarly(page, data.route, settings);
      await field.fill("Not finished yet");
      settings.release();
      const reader = await context.newPage();
      await reader.goto(data.route);
      await expect(reader.getByTestId("task-chat-history-content")).toBeVisible();
      await card(reader).getByRole("button", { name: "Open title and text" }).click();
      await expect(editor(reader)).toBeVisible();
      await expect(field).toHaveValue("Not finished yet");
      expect(writes).toEqual([]);
      expect(await titleBox(reader).inputValue()).toBe(data.issue.title);
      expect((await data.stored()).title).toBe(data.issue.title);
    } finally {
      settings.release();
      await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
    }
  });

  test("a title started during loading cannot replace a colleague's change", async ({ page, request }) => {
    const data = await fixture(request);
    const settings = gate();
    try {
      const field = await startEarly(page, data.route, settings);
      await field.fill("My edit");
      await json(await request.fetch(`/api/issues/${data.issue.id}`, { method: "PATCH", data: { title: "Other final" } }));
      await expect(page.locator('nav[aria-label="breadcrumb"]').getByText("Other final", { exact: true }).first()).toBeAttached();
      await field.press("Enter");
      settings.release();
      await card(page).getByRole("button", { name: "Open title and text" }).click();
      expect((await data.stored()).title).toBe("Other final");
      await expect(conflict(page)).toContainText("Other final");
      await expect(titleBox(page)).toHaveValue("My edit");
    } finally {
      settings.release();
      await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
    }
  });

  test("a crashed loading writer leaves its own title beside another live draft", async ({ page, context, request }) => {
    const data = await fixture(request);
    const settings = gate();
    try {
      const field = await startEarly(page, data.route, settings);
      const other = await context.newPage();
      await other.goto(data.route);
      await openPage(other, data.issue.title);
      await titleBox(other).fill("Other unfinished draft");
      await page.bringToFront();
      await field.fill("Last words before crash");
      const session = await context.newCDPSession(page);
      const crashed = page.waitForEvent("crash");
      session.send("Page.crash").catch(() => {});
      await crashed;
      const reader = await context.newPage();
      await reader.goto(data.route);
      await expect(reader.getByTestId("task-chat-history-content")).toBeVisible();
      await expect.poll(async () => (await data.stored()).title).toBe("Last words before crash");
      await expect(titleBox(other)).toHaveValue("Other unfinished draft");
      await expect(conflict(other)).toBeVisible();
    } finally {
      settings.release();
      await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
    }
  });
});

/** The page cannot know whether such a save arrived. It sends it again, and the server says so without writing twice. */
test.describe("a save that arrived, but whose answer was lost", () => {
  test.use({ serviceWorkers: "block" });

  /** The first save reaches the server. Its answer waits, and then the connection breaks instead. */
  async function loseFirstAnswer(page: Page, path: string) {
    const arrived = gate();
    const lose = gate();
    const writes: Record<string, string>[] = [];
    page.context().on("request", sent => {
      if (sent.method() === "PATCH" && new URL(sent.url()).pathname === path) writes.push(sent.postDataJSON());
    });
    let first = true;
    await page.route(`**${path}`, async route => {
      if (route.request().method() !== "PATCH" || !first) return route.continue();
      first = false;
      expect((await route.fetch()).ok()).toBe(true);
      arrived.release();
      await lose.wait;
      if (!page.isClosed()) await route.abort("connectionreset").catch(() => {});
    });
    return { writes, arrived: arrived.wait, lose: lose.release };
  }
  const kept = (page: Page, id: string) => page.evaluate(id => Object.keys(localStorage).filter(key => key.includes(`:issue:${id}:`) && key.includes("inline-draft")), id);

  for (const titles of [["Agenda for review", "Agenda"], ["Agenda for review", "Agenda", "Final agenda"]]) {
    test(`what was written after it follows, with no conflict (${titles.length} edits)`, async ({ page, request }) => {
      const data = await fixture(request);
      const path = `/api/issues/${data.issue.id}`;
      await json(await request.fetch(path, { method: "PATCH", data: { title: "Agenda" } }));
      const first = await loseFirstAnswer(page, path);
      try {
        await page.goto(data.route);
        await expect(card(page).getByRole("heading")).toHaveText("Agenda", { timeout: 30_000 });
        for (const title of titles) {
          await card(page).getByRole("button", { name: "Open title and text" }).click();
          await titleBox(page).fill(title);
          await backToTask(page);
          await first.arrived;
        }
        first.lose();
        await expect.poll(async () => ({ title: (await data.stored()).title, kept: await kept(page, data.issue.id) }), { timeout: 20_000 })
          .toEqual({ title: titles.at(-1), kept: [] });
        await expect(card(page).getByRole("heading")).toHaveText(titles.at(-1)!);
        await expect(card(page).getByText("Draft", { exact: true })).toHaveCount(0);
        await card(page).getByRole("button", { name: "Open title and text" }).click();
        await expect(titleBox(page)).toHaveValue(titles.at(-1)!);
        await expect(conflict(page)).toHaveCount(0);
      } finally {
        first.lose();
        await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
      }
    });
  }

  test("a colleague who put the old title back keeps it", async ({ page, request }) => {
    const data = await fixture(request);
    const path = `/api/issues/${data.issue.id}`;
    const first = await loseFirstAnswer(page, path);
    try {
      await page.goto(data.route);
      await openPage(page, data.issue.title);
      await titleBox(page).fill("My title");
      await backToTask(page);
      await first.arrived;
      expect((await data.stored()).title).toBe("My title");
      await json(await request.fetch(path, { method: "PATCH", data: { title: data.issue.title } }));
      first.lose();
      await expect.poll(() => first.writes.length, { timeout: 20_000 }).toBeGreaterThan(1);
      await expect.poll(() => kept(page, data.issue.id), { timeout: 20_000 }).toEqual([]);
      expect((await data.stored()).title).toBe(data.issue.title);
      await expect(card(page).getByRole("heading")).toHaveText(data.issue.title);
      await openPage(page, data.issue.title);
      await expect(conflict(page)).toHaveCount(0);
    } finally {
      first.lose();
      await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
    }
  });

  test("a colleague who put the old title back keeps it, also when the page crashed before", async ({ page, context, request }) => {
    const data = await fixture(request);
    const path = `/api/issues/${data.issue.id}`;
    const first = await loseFirstAnswer(page, path);
    const addText = async (text: string) => {
      await editor(page).getByText("The first paragraph of the task", { exact: false }).click();
      await page.keyboard.press("End");
      await page.keyboard.type(` ${text}`);
      await expect(editor(page)).toContainText(text);
    };
    try {
      await page.goto(data.route);
      await openPage(page, data.issue.title);
      await addText("First addition.");
      await titleBox(page).fill("My title");
      await backToTask(page);
      await first.arrived;
      await openPage(page, "My title");
      await addText("Second addition.");
      await backToTask(page);
      await openPage(page, "My title");
      await titleBox(page).fill("");
      await json(await request.fetch(path, { method: "PATCH", data: { title: "A colleague's title" } }));
      await json(await request.fetch(path, { method: "PATCH", data: { title: data.issue.title } }));
      await backToTask(page);
      await card(page).getByRole("button", { name: "Open title and text" }).click();
      await titleBox(page).fill("");
      const session = await context.newCDPSession(page);
      const crashed = page.waitForEvent("crash");
      session.send("Page.crash").catch(() => {});
      await crashed;
      first.lose();

      const next = await context.newPage();
      await next.goto(data.route);
      await expect.poll(async () => (await data.stored()).description, { timeout: 30_000 }).toContain("Second addition.");
      await expect.poll(() => kept(next, data.issue.id), { timeout: 20_000 }).toEqual([]);
      const stored = await data.stored();
      expect(stored.title).toBe(data.issue.title);
      expect(stored.description).toContain("First addition.");
      await openPage(next, data.issue.title);
      await expect(titleBox(next)).toHaveValue(data.issue.title);
      await expect(conflict(next)).toHaveCount(0);
    } finally {
      first.lose();
      await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
    }
  });

  test("a copy of it that arrives much later does not bring back a title that was taken back", async ({ page, context, request }) => {
    const data = await fixture(request);
    const path = `/api/issues/${data.issue.id}`;
    let late: object | undefined;
    await page.route(`**${path}`, async route => {
      if (route.request().method() !== "PATCH") return route.continue();
      // Still under way when the page is told that the connection broke.
      late ??= route.request().postDataJSON() as object;
      await route.abort("connectionreset");
    });
    try {
      await page.goto(data.route);
      await openPage(page, data.issue.title);
      await titleBox(page).fill("Taken back later");
      await backToTask(page);
      await expect.poll(() => late).toBeDefined();
      const session = await context.newCDPSession(page);
      const crashed = page.waitForEvent("crash");
      session.send("Page.crash").catch(() => {});
      await crashed;

      const next = await context.newPage();
      await next.goto(data.route);
      await expect.poll(async () => (await data.stored()).title, { timeout: 30_000 }).toBe("Taken back later");
      await expect(card(next).getByRole("heading")).toHaveText("Taken back later");
      await openPage(next, "Taken back later");
      await titleBox(next).fill(data.issue.title);
      await backToTask(next);
      await expect.poll(async () => (await data.stored()).title).toBe(data.issue.title);
      await json(await request.fetch(path, { method: "PATCH", data: late }));
      expect((await data.stored()).title).toBe(data.issue.title);
    } finally {
      await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
    }
  });

  test("a page that takes over a crashed tab's save while it reads the task settles it without a key", async ({ page, context, request }) => {
    const data = await fixture(request);
    const path = `/api/issues/${data.issue.id}`;
    const other = await context.newPage();
    const answer = gate();
    const reading = gate();
    const read = gate();
    let saved = false;
    // The first tab's save never arrives. The second tab's does, and the read that follows its late answer is held.
    await page.route(`**${path}`, route => route.request().method() === "PATCH" ? route.abort("connectionreset") : route.continue());
    await other.route(url => url.pathname === path, async route => {
      if (route.request().method() === "PATCH" && !saved) {
        saved = true;
        const response = await route.fetch();
        await answer.wait;
        return route.fulfill({ response });
      }
      if (route.request().method() === "GET" && route.request().url().includes("view=core") && saved) {
        reading.release();
        await read.wait;
      }
      await route.continue();
    });
    try {
      for (const tab of [page, other]) {
        await tab.goto(data.route);
        await openPage(tab, data.issue.title);
      }
      await titleBox(other).fill("Second tab");
      await titleBox(page).fill("First tab");
      await backToTask(page);
      await expect.poll(() => page.evaluate(id => Object.entries(localStorage).some(([key, value]) =>
        key.endsWith(`:issue:${id}:title`) && JSON.parse(value).inFlight === "First tab"), data.issue.id)).toBe(true);
      const session = await context.newCDPSession(page);
      const crashed = page.waitForEvent("crash");
      session.send("Page.crash").catch(() => {});
      await crashed;
      await backToTask(other);
      await expect.poll(async () => (await data.stored()).title).toBe("Second tab");
      // The page hears of its own change before the answer, so it reads the task once more.
      await expect(other.locator('nav[aria-label="breadcrumb"]').getByText("Second tab", { exact: true }).first()).toBeAttached();
      answer.release();
      await reading.wait;
      await expect.poll(() => other.evaluate(id => Object.keys(localStorage).filter(key => key.includes("inline-draft") && key.endsWith(`:issue:${id}:title`)).length, data.issue.id)).toBe(1);
      await expect(card(other).getByRole("heading")).toHaveText("First tab");
      read.release();
      await card(other).getByRole("button", { name: "Open title and text" }).click();
      await expect(conflict(other)).toBeVisible({ timeout: 20_000 });
      await expect(titleBox(other)).toHaveValue("First tab");
      expect((await data.stored()).title).toBe("Second tab");
    } finally {
      answer.release();
      read.release();
      await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
    }
  });
});

test.describe("somebody else's newer text", () => {
  test.use({ serviceWorkers: "block" });

  for (const pause of ["before the first key", "after a save"] as const) {
    test(`does not move in under the caret (${pause})`, async ({ page, request }) => {
      const theirs = "What somebody else wrote in the pause.";
      const data = await fixture(request);
      const path = `/api/issues/${data.issue.id}`;
      await json(await request.fetch(path, { method: "PATCH", data: { description: "What we agreed on." } }));
      const arrived = gate();
      const answer = gate();
      let held = false;
      await page.route(`**${path}`, async route => {
        if (route.request().method() !== "PATCH" || held) return route.continue();
        held = true;
        const response = await route.fetch();
        arrived.release();
        await answer.wait;
        await route.fulfill({ response });
      });
      const caretToEnd = async () => {
        await editor(page).click();
        await page.keyboard.press("Control+End");
        await page.evaluate(async () => { for (let frame = 0; frame < 2; frame += 1) await new Promise(resolve => requestAnimationFrame(resolve)); });
      };
      let mine = "What we agreed on.";
      try {
        await page.goto(data.route);
        await openPage(page, data.issue.title);
        await expect(editor(page)).toHaveText(mine);
        await caretToEnd();
        if (pause === "after a save") {
          await page.keyboard.type(" Today.");
          mine += " Today.";
          await backToTask(page);
          await arrived.wait;
          await openPage(page, data.issue.title);
          await caretToEnd();
          answer.release();
          await expect(textPage(page).getByTestId("task-text-status")).toHaveText("Saved");
        }
        await json(await request.fetch(path, { method: "PATCH", data: { title: "Heard of", description: theirs } }));
        // The page knows of the change: the title beside it has moved. The person is still in the text.
        await expect(titleBox(page)).toHaveValue("Heard of");
        await expect(editor(page)).toHaveText(mine);
        await page.keyboard.type(" And more");
        await expect(editor(page)).toHaveText(`${mine} And more`);
        await expect(conflict(page)).toContainText(theirs);
        expect((await data.stored()).description).toBe(theirs);

        // With one's own words taken out again, the text shows the newer one as soon as the person leaves it.
        for (let key = 0; key < " And more".length; key += 1) await page.keyboard.press("Backspace");
        await expect(editor(page)).toHaveText(mine);
        await titleBox(page).click();
        await expect(editor(page)).toHaveText(theirs);
        await expect(conflict(page)).toHaveCount(0);
        await backToTask(page);
        expect((await data.stored()).description).toBe(theirs);
      } finally {
        answer.release();
        await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
      }
    });
  }
});

test.describe("one's own saved title", () => {
  test.use({ serviceWorkers: "block" });

  test("still goes after two refusals, once the title it started from is back", async ({ page, request }) => {
    const data = await fixture(request);
    const path = `/api/issues/${data.issue.id}`;
    // The page has heard of a colleague's title once its breadcrumb shows it.
    const colleague = async (title: string) => {
      await json(await request.fetch(path, { method: "PATCH", data: { title } }));
      await expect(page.locator('nav[aria-label="breadcrumb"]').getByText(title, { exact: true }).first()).toBeAttached();
    };
    let refused = 0;
    await page.route(`**${path}`, async route => {
      if (route.request().method() !== "PATCH" || refused === 2) return route.continue();
      refused += 1;
      await colleague(`A colleague's title ${refused}`);
      const response = await route.fetch();
      expect(response.status()).toBe(409);
      await colleague(data.issue.title);
      await route.fulfill({ response });
    });
    try {
      await page.goto(data.route);
      await openPage(page, data.issue.title);
      await titleBox(page).fill("My title");
      await backToTask(page);
      await expect.poll(async () => (await data.stored()).title, { timeout: 30_000 }).toBe("My title");
      await expect(card(page).getByText("Draft", { exact: true })).toHaveCount(0);
      expect(refused).toBe(2);
    } finally {
      await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
    }
  });

  test("needs no choice once somebody else has written the same", async ({ page, request }) => {
    const data = await fixture(request);
    const path = `/api/issues/${data.issue.id}`;
    try {
      await page.goto(data.route);
      await openPage(page, data.issue.title);
      await titleBox(page).fill("Same title");
      await json(await request.fetch(path, { method: "PATCH", data: { title: "A colleague's title" } }));
      await expect(conflict(page)).toContainText("A colleague's title");
      await backToTask(page);
      await card(page).getByRole("button", { name: "Open title and text" }).click();
      await titleBox(page).fill("");
      await json(await request.fetch(path, { method: "PATCH", data: { title: "Same title" } }));
      await expect(conflict(page)).toContainText("Same title");
      await backToTask(page);
      await expect(card(page).getByRole("heading")).toHaveText("Same title");
      await expect(card(page).getByText("Draft", { exact: true })).toHaveCount(0);
      await openPage(page, "Same title");
      await expect(conflict(page)).toHaveCount(0);
    } finally {
      await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
    }
  });

  test("stays the start of the next edit while the page still reads the task", async ({ page, request }) => {
    const data = await fixture(request);
    const path = `/api/issues/${data.issue.id}`;
    const read = gate();
    const reading = gate();
    try {
      await page.goto(data.route);
      const first = await holdFirstAnswer(page, path, data.issue.title);
      // A change beside it crosses the answer, so the page reads the task once more; that read takes its time.
      await json(await request.fetch(path, { method: "PATCH", data: { description: "Written meanwhile" } }));
      await expect(editor(page)).toHaveText("Written meanwhile");
      await page.route(url => url.pathname === path && url.searchParams.get("view") === "core", async route => {
        reading.release();
        await read.wait;
        await route.continue();
      });
      await titleBox(page).fill("");
      first.release();
      await reading.wait;
      await backToTask(page);
      await expect(card(page).getByRole("heading")).toHaveText("First");
      await card(page).getByRole("button", { name: "Open title and text" }).click();
      await expect(titleBox(page)).toHaveValue("First");
      await titleBox(page).fill("Second");
      await backToTask(page);
      read.release();
      await expect.poll(async () => (await data.stored()).title, { timeout: 20_000 }).toBe("Second");
      await expect(card(page).getByText("Draft", { exact: true })).toHaveCount(0);
      expect(first.writes.map(write => write.expectedTitle)).toEqual([data.issue.title, "First"]);
    } finally {
      read.release();
      await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
    }
  });
});

/** Another browser tab comes to the front for a while. This one loses the focus, but its caret stays where it was. */
async function otherTab(page: Page, meanwhile: () => Promise<unknown> = async () => {}) {
  const focus = await page.context().newCDPSession(page);
  await focus.send("Emulation.setFocusEmulationEnabled", { enabled: false });
  const other = await page.context().newPage();
  await other.goto("about:blank");
  await other.bringToFront();
  await expect.poll(() => page.evaluate(() => document.hasFocus())).toBe(false);
  await meanwhile();
  await other.close();
  await page.bringToFront();
  await focus.send("Emulation.setFocusEmulationEnabled", { enabled: true });
  await expect.poll(() => page.evaluate(() => document.hasFocus())).toBe(true);
}
const crumb = (page: Page, title: string) => expect(page.locator('nav[aria-label="breadcrumb"]').getByText(title, { exact: true }).first()).toBeAttached();
const frames = (page: Page, count: number) => page.evaluate(async count => {
  for (let frame = 0; frame < count; frame += 1) await new Promise(resolve => requestAnimationFrame(resolve));
}, count);
const keptCopies = (page: Page, id: string) => page.evaluate(id => Object.keys(localStorage).filter(key => key.includes("inline-draft") && key.includes(`:issue:${id}:`)).length, id);

test.describe("the page beside other tabs, people and boxes", () => {
  test.use({ serviceWorkers: "block" });
  let data: Awaited<ReturnType<typeof fixture>>;
  let change: (texts: { title?: string; description?: string }) => Promise<unknown>;
  test.beforeEach(async ({ page, request }) => {
    data = await fixture(request);
    change = async texts => json(await request.fetch(`/api/issues/${data.issue.id}`, { method: "PATCH", data: texts }));
    await change({ title: "Agenda", description: "See the plan" });
    await page.goto(data.route);
    await openPage(page, "Agenda");
  });
  test.afterEach(async ({ request }) => {
    await request.fetch(`/api/companies/${data.company.id}`, { method: "PATCH", data: { status: "archived" } });
  });
  const intoTitle = async (page: Page) => { await titleBox(page).click(); await page.keyboard.press("End"); };
  const intoText = async (page: Page) => {
    await editor(page).click();
    await page.keyboard.press("Control+End");
    await frames(page, 2);
  };

  test("a newer title does not move in under the caret while another tab is in front", async ({ page }) => {
    await intoTitle(page);
    await otherTab(page, async () => { await change({ title: "Renamed" }); await crumb(page, "Renamed"); });
    await expect(titleBox(page)).toHaveValue("Agenda");
    await page.keyboard.type(" and more");
    await expect(titleBox(page)).toHaveValue("Agenda and more");
    await expect(conflict(page)).toContainText("Renamed");
    expect((await data.stored()).title).toBe("Renamed");
    for (let key = 0; key < " and more".length; key += 1) await page.keyboard.press("Backspace");
    await editor(page).click();
    await expect(titleBox(page)).toHaveValue("Renamed");
    await expect(conflict(page)).toHaveCount(0);
    await backToTask(page);
    expect((await data.stored()).title).toBe("Renamed");
  });

  for (const how of ["Back", "Escape", "a click into the text"]) {
    test(`a letter typed into the title and taken out leaves a newer title alone (${how})`, async ({ page }) => {
      const writes: string[] = [];
      page.on("request", sent => { if (sent.method() === "PATCH") writes.push(sent.url()); });
      await intoTitle(page);
      await page.keyboard.type("x");
      await page.keyboard.press("Backspace");
      await change({ title: "Renamed" });
      await crumb(page, "Renamed");
      await expect(titleBox(page)).toHaveValue("Agenda");
      if (how === "a click into the text") {
        await editor(page).click();
        await expect(titleBox(page)).toHaveValue("Renamed");
      }
      if (how === "Escape") await page.keyboard.press("Escape");
      else await textPage(page).getByRole("button", { name: "Back to task" }).click();
      await expect(card(page).getByRole("heading")).toHaveText("Renamed");
      expect((await data.stored()).title).toBe("Renamed");
      expect(writes).toEqual([]);
    });
  }

  test("words taken back while their save is out go away on the server too, also with a change of tab in between", async ({ page }) => {
    const held = gate();
    const answer = gate();
    let first = true;
    await page.route(`**/api/issues/${data.issue.id}`, async route => {
      if (route.request().method() !== "PATCH" || !first) return route.continue();
      first = false;
      const response = await route.fetch();
      held.release();
      await answer.wait;
      await route.fulfill({ response });
    });
    await intoText(page);
    await page.keyboard.type(" XY");
    await backToTask(page);
    await held.wait;
    expect((await data.stored()).description).toBe("See the plan XY");
    await openPage(page, "Agenda");
    await intoText(page);
    for (let key = 0; key < 3; key += 1) await page.keyboard.press("Backspace");
    await otherTab(page);
    answer.release();
    await expect(editor(page)).toHaveText("See the plan");
    await backToTask(page);
    await expect.poll(async () => (await data.stored()).description).toBe("See the plan");
    await expect.poll(() => keptCopies(page, data.issue.id)).toBe(0);
  });

  test("an emptied title stays empty over a change of tab", async ({ page }) => {
    await titleBox(page).fill("");
    await otherTab(page, async () => { await change({ title: "Renamed" }); await crumb(page, "Renamed"); });
    await expect(titleBox(page)).toHaveValue("");
    await page.keyboard.type("Pasted name");
    await expect(titleBox(page)).toHaveValue("Pasted name");
    await expect(conflict(page)).toContainText("Renamed");
  });

  for (const colleague of [false, true]) {
    test(`the address of a link goes into its box${colleague ? ", and somebody else's newer text stays out of it" : ""}`, async ({ page }) => {
      await intoText(page);
      for (let key = 0; key < 4; key += 1) await page.keyboard.press("Shift+ArrowLeft");
      // The editor learns of a selection from an event after the keys. A person is slower than that.
      await expect.poll(() => page.evaluate(() => getSelection()!.toString())).toBe("plan");
      await frames(page, 10);
      await page.keyboard.press("Control+k");
      const address = page.locator('input[name="url"]');
      await expect(address).toBeFocused();
      if (colleague) {
        await address.click();
        await change({ title: "Heard of", description: "All new" });
        await expect(titleBox(page)).toHaveValue("Heard of");
      }
      await page.keyboard.type("https://example.com/a");
      await expect(address).toHaveValue("https://example.com/a");
      await page.keyboard.press("Enter");
      await expect(editor(page).getByRole("link", { name: "plan" })).toBeVisible();
      await expect(editor(page)).toHaveText("See the plan");
      if (colleague) await expect(conflict(page)).toContainText("All new");
      await backToTask(page);
      if (colleague) expect((await data.stored()).description).toBe("All new");
      else await expect.poll(async () => (await data.stored()).description).toBe("See the [plan](https://example.com/a)");
    });
  }

  test("Escape in the link box closes only the box", async ({ page }) => {
    await intoText(page);
    for (let key = 0; key < 4; key += 1) await page.keyboard.press("Shift+ArrowLeft");
    await page.keyboard.press("Control+k");
    await expect(page.locator('input[name="url"]')).toBeFocused();
    await page.keyboard.press("Escape");
    await expect(page.locator('input[name="url"]')).toHaveCount(0);
    await expect(editor(page)).toHaveText("See the plan");
  });

  test("keys pressed right after opening start nothing in the app, and closing gives the focus back to the card", async ({ page }) => {
    await expect(textPage(page)).toHaveAttribute("aria-modal", "true");
    const address = page.url();
    for (const key of ["c", "y", "[", "]", "/"]) await page.keyboard.press(key);
    await expect(page.getByRole("dialog")).toHaveCount(1);
    expect(page.url()).toBe(address);
    await page.keyboard.press("Escape");
    await expect(textPage(page)).toHaveCount(0);
    await expect(card(page).getByRole("button", { name: "Agenda", exact: true })).toBeFocused();
  });

  test("refused words stay on the page when the browser has no room to keep them", async ({ page }) => {
    await page.evaluate(() => {
      const set = Storage.prototype.setItem;
      Storage.prototype.setItem = function (key: string, value: string) {
        if (key.includes("inline-draft")) throw new DOMException("full", "QuotaExceededError");
        return set.call(this, key, value);
      };
    });
    await intoText(page);
    await change({ title: "Heard of", description: "All new" });
    await expect(titleBox(page)).toHaveValue("Heard of");
    await page.keyboard.type(" mine");
    await titleBox(page).click();
    await expect(editor(page)).toHaveText("See the plan mine");
    await expect(conflict(page)).toContainText("All new");
    await expect(textPage(page).getByTestId("task-text-status")).toHaveText("Not saved");
    await backToTask(page);
    await openPage(page, "Heard of");
    await expect(editor(page)).toHaveText("See the plan mine");
    await expect(conflict(page)).toContainText("All new");
    expect((await data.stored()).description).toBe("All new");
  });

  test("a text the person has left follows what a second tab writes", async ({ page, context }) => {
    await intoText(page);
    const second = await context.newPage();
    await second.goto(data.route);
    await openPage(second, "Agenda");
    await intoText(second);
    await second.keyboard.type(" from the second tab");
    await titleBox(page).click();
    await backToTask(second);
    await expect.poll(async () => (await data.stored()).description).toBe("See the plan from the second tab");
    await expect(editor(page)).toHaveText("See the plan from the second tab");
    await change({ description: "Newer still" });
    await expect(editor(page)).toHaveText("Newer still");
  });
});

async function notesTask(request: APIRequestContext) {
  const company = await json(await request.post("/api/companies", { data: { name: `Notes ${Date.now()}` } }));
  const issue = await json(await request.post(`/api/companies/${company.id}/issues`, {
    data: { title: "Agenda", description: "Initial notes", status: "backlog" },
  }));
  const news = await json(await request.get("/api/announcements/current"));
  if (news) await request.post(`/api/announcements/${news.id}/dismiss`, { data: { companyId: company.id } });
  const path = `/api/issues/${issue.id}`;
  const read = async () => json(await request.get(path)) as Promise<{ title: string; description: string }>;
  const change = async (data: object) => json(await request.patch(path, { data }));
  return { company, issue, path, read, change, url: `/${company.issuePrefix}/issues/${issue.identifier}` };
}

const openNotes = async (page: Page) => {
  await card(page).getByRole("button", { name: "Open title and text" }).click();
  await expect(editor(page)).toBeVisible();
};
const beginNotes = async (page: Page) => {
  await openNotes(page);
  await editor(page).click();
  await page.keyboard.press("Control+End");
  await frames(page, 2);
};

// A reverse proxy with a real plain HTTP origin. Only the test name changes.
async function localNetwork(baseURL: string) {
  const to = new URL(baseURL);
  const proxy = http.createServer((request, response) => {
    const headers = { ...request.headers, host: to.host };
    if (headers.origin) headers.origin = to.origin;
    if (headers.referer) headers.referer = headers.referer.replace(/^http:\/\/[^/]+/, to.origin);
    const upstream = http.request({ hostname: to.hostname, port: to.port, path: request.url, method: request.method, headers },
      result => { response.writeHead(result.statusCode!, result.headers); result.pipe(response); });
    upstream.on("error", () => response.destroy());
    request.pipe(upstream);
    response.on("close", () => upstream.destroy());
  });
  await new Promise<void>(resolve => proxy.listen(0, "127.0.0.1", resolve));
  return {
    origin: `http://paperclip.test:${(proxy.address() as { port: number }).port}`,
    close: () => { proxy.close(); proxy.closeAllConnections(); },
  };
}

test.describe("plain HTTP", () => {
  test.use({ serviceWorkers: "block" });
  for (const how of ["Back", "reload", "another tab", "live writer"] as const) {
    test(`open and save on the local network: ${how}`, async ({ page, context, request, baseURL }) => {
      const data = await notesTask(request);
      const proxy = await localNetwork(baseURL!);
      try {
        const url = proxy.origin + data.url;
        await page.goto(url);
        expect(await page.evaluate(() => isSecureContext)).toBe(false);
        await beginNotes(page);
        if (how === "Back") {
          await titleBox(page).fill("New agenda");
          await backToTask(page);
          await expect.poll(async () => (await data.read()).title).toBe("New agenda");
          return;
        }
        await page.keyboard.type(" mine");
        await expect.poll(() => keptCopies(page, data.issue.id)).toBe(1);
        if (how === "live writer") {
          const reader = await context.newPage();
          await reader.goto(url);
          await openNotes(reader);
          await expect(editor(reader)).toHaveText("Initial notes");
          expect((await data.read()).description).toBe("Initial notes");
          const crashed = page.waitForEvent("crash");
          const session = await context.newCDPSession(page);
          void session.send("Page.crash").catch(() => {});
          await crashed;
          await expect(editor(reader)).toHaveText("Initial notes mine");
        } else {
          const stopped = gate();
          await page.route("**/api/issues/*", route => {
            if (route.request().method() !== "PATCH") return route.continue();
            stopped.release();
            return route.abort("connectionreset");
          });
          await backToTask(page);
          await stopped.wait;
          if (how === "reload") {
            await page.unroute("**/api/issues/*");
            await page.reload();
          } else {
            await page.close();
            page = await context.newPage();
            await page.goto(url);
          }
          await openNotes(page);
          await expect(editor(page)).toHaveText("Initial notes mine");
        }
        await expect.poll(async () => (await data.read()).description).toBe("Initial notes mine");
      } finally { proxy.close(); }
    });
  }
});

async function sendFiles(page: Page, way: "paste" | "drop" | "beside", count = 1, extraBytes = 0) {
  const target = way === "beside" ? titleBox(page).locator("..") : editor(page);
  return target.evaluate((node, { way, count, extraBytes }) => {
    const transfer = new DataTransfer();
    for (let index = 0; index < count; index++) {
      const data = Uint8Array.from(atob("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg=="),
        character => character.charCodeAt(0));
      transfer.items.add(way === "beside" ? new File(["Notes"], "notes.txt", { type: "text/plain" })
        : new File([data, new Uint8Array(extraBytes)], `pic-${index}.png`, { type: "image/png" }));
    }
    const options = { bubbles: true, cancelable: true };
    if (way === "paste") return !node.dispatchEvent(new ClipboardEvent("paste", { ...options, clipboardData: transfer }));
    const results = ["dragenter", "dragover", "drop"].map(type =>
      !node.dispatchEvent(new DragEvent(type, { ...options, dataTransfer: transfer })));
    return results[1] && results[2];
  }, { way, count, extraBytes });
}

test.describe("finishing the task text", () => {
  test.use({ serviceWorkers: "block" });
  for (const how of ["blur", "Escape", "Back", "history", "own answer", "colleague", "overwrite", "title", "drop", "several", "reopen"] as const) {
    test(`late picture: ${how}`, async ({ page, request }) => {
      const data = await notesTask(request);
      await page.goto(data.url);
      await beginNotes(page);
      const release = gate();
      const count = how === "several" ? 3 : 1;
      let uploads = 0;
      await page.route("**/attachments", async route => {
        if (route.request().method() === "POST") { uploads++; await release.wait; }
        await route.continue();
      });
      const sent = gate();
      const answer = gate();
      if (how === "own answer") {
        await page.route("**/api/issues/*", async route => {
          if (route.request().method() !== "PATCH") return route.continue();
          const response = await route.fetch();
          sent.release();
          await answer.wait;
          await route.fulfill({ response });
        });
        await page.keyboard.type(" mine");
        await backToTask(page);
        await sent.wait;
        await beginNotes(page);
      }
      if (how === "overwrite") await page.keyboard.type(" mine");
      await sendFiles(page, how === "drop" ? "drop" : "paste", count);
      if (how === "Escape") await page.keyboard.press("Escape");
      await expect.poll(() => uploads).toBe(count);
      if (how === "own answer") {
        const delivered = page.waitForResponse(r => r.request().method() === "PATCH");
        answer.release();
        await delivered;
      }
      if (how === "overwrite" || how === "colleague") {
        await data.change({ title: "New agenda", description: "Other text" });
        await expect(titleBox(page)).toHaveValue("New agenda");
        if (how === "overwrite") await expect(conflict(page)).toContainText("Other text");
      }
      if (how === "blur" || how === "drop" || how === "several") await textPage(page).getByRole("button", { name: "Back to task" }).focus();
      if (how === "title") {
        await titleBox(page).fill("Agenda for the m");
        await titleBox(page).press("End");
      }
      if (how === "history") await page.goBack();
      if (how === "Back" || how === "reopen") await backToTask(page);
      const closed = how === "Escape" || how === "Back" || how === "history" || how === "reopen";
      if (closed) {
        await expect(textPage(page)).toHaveCount(0);
        await expect.soft(card(page)).toContainText("Uploading");
      }
      if (how === "reopen") {
        await beginNotes(page);
        await page.keyboard.type(" newer");
      }
      release.release();
      const pictures = (value: string) => value.split("/api/attachments/").length - 1;
      if (!closed || how === "reopen") {
        await expect(editor(page).locator('img[src*="/api/attachments/"]')).toHaveCount(count);
        if (how === "title") {
          await page.keyboard.type("eeting on Tuesday", { delay: 40 });
          await expect.soft(titleBox(page)).toBeFocused();
        }
        if (how === "overwrite" || how === "colleague") {
          await expect(conflict(page)).toContainText("Other text");
          await expect.poll(() => page.evaluate(id => Object.entries(localStorage).some(([key, value]) =>
            key.includes("inline-draft") && key.includes(id) && JSON.parse(value).draft.includes("/api/attachments/")), data.issue.id)).toBe(true);
          if (how === "colleague") {
            await backToTask(page);
            expect((await data.read()).description).toBe("Other text");
            return;
          }
          await conflict(page).getByRole("button", { name: "Overwrite remote" }).click();
        }
        if (how === "reopen") {
          await expect.poll(async () => pictures((await data.read()).description)).toBe(1);
          expect((await data.read()).description).not.toContain("newer");
          await expect(editor(page)).toContainText("newer");
        }
        await backToTask(page);
      }
      await expect.poll(async () => pictures((await data.read()).description)).toBe(count);
      const stored = await data.read();
      expect(stored.description).toContain("Initial notes");
      if (how === "title") expect(stored.title).toBe("Agenda for the meeting on Tuesday");
      if (how === "own answer" || how === "overwrite") expect(stored.description).toContain("mine");
      if (how === "reopen") expect(stored.description).toContain("newer");
      await expect.poll(() => keptCopies(page, data.issue.id)).toBe(0);
    });
  }


  for (const exit of ["button", "Escape", "browser Back", "another task"] as const) {
    for (const later of ["a colleague", "the same writer"] as const) {
      test(`picture still uploading after ${exit}: ${later} writes next`, async ({ page, request }) => {
        const data = await notesTask(request);
        const other = await json(await request.post(`/api/companies/${data.company.id}/issues`, {
          data: { title: "Second task", status: "backlog" },
        }));
        await page.goto(data.url);
        await beginNotes(page);
        const release = gate();
        const arrived = gate();
        const sent: { description: string; expectedDescription: string }[] = [];
        page.on("request", r => {
          if (r.method() === "PATCH" && new URL(r.url()).pathname === data.path && r.postDataJSON().description !== undefined) {
            sent.push(r.postDataJSON());
          }
        });
        await page.route("**/attachments", async route => {
          if (route.request().method() === "POST") { arrived.release(); await release.wait; }
          await route.continue();
        });
        const leave = async () => {
          if (exit === "button") await backToTask(page);
          if (exit === "Escape") await page.keyboard.press("Escape");
          if (exit === "browser Back") await page.goBack();
          if (exit === "another task") {
            await page.evaluate(path => {
              history.pushState({ idx: history.state.idx + 1 }, "", path);
              dispatchEvent(new PopStateEvent("popstate", { state: history.state }));
            }, `/${data.company.issuePrefix}/issues/${other.identifier}`);
            await expect(card(page)).toContainText("Second task");
          }
          await expect(textPage(page)).toHaveCount(0);
        };
        const returnToEditor = async () => {
          if (exit === "another task") await page.goBack();
          else await openNotes(page);
          await expect(editor(page)).toContainText("Initial notes");
        };

        await sendFiles(page, "paste");
        await arrived.wait;
        await leave();
        if (later === "a colleague") {
          await data.change({ title: "Changed by colleague", description: "Colleague notes" });
          if (exit !== "another task") await expect(card(page)).toContainText("Changed by colleague");
        } else {
          await returnToEditor();
          await caretToStart(page);
          await page.keyboard.type("Later words. ");
          await expect(editor(page)).toContainText("Later words. Initial notes");
          await leave();
        }
        const response = page.waitForResponse(r => r.request().method() === "POST" && r.url().endsWith("/attachments"));
        release.release();
        const image = await response;
        expect(image.ok()).toBe(true);
        const { contentPath } = await image.json();
        expect(contentPath).toContain("/api/attachments/");
        if (later === "a colleague") {
          await expect.poll(() => page.evaluate(({ id, contentPath }) => Object.entries(localStorage).some(([key, value]) => {
            if (!key.includes("inline-draft") || !key.endsWith(`:issue:${id}:description`)) return false;
            const copy = JSON.parse(value);
            return copy.base === "Initial notes" && copy.draft.includes(contentPath);
          }), { id: data.issue.id, contentPath })).toBe(true);
          if (exit !== "another task") await expect(card(page)).toContainText("Out of date");
          await returnToEditor();
          await expect(conflict(page)).toContainText("Colleague notes");
          await expect(editor(page).locator("img")).toHaveAttribute("src", contentPath);
          expect((await data.read()).description).toBe("Colleague notes");
          expect(sent.every(save => save.expectedDescription === "Initial notes")).toBe(true);
        } else {
          await expect.poll(async () => (await data.read()).description).toContain(contentPath);
          expect((await data.read()).description).toContain("Later words. Initial notes");
          await expect.poll(() => keptCopies(page, data.issue.id)).toBe(0);
          expect(sent.at(-1)?.description).toContain("Later words. Initial notes");
        }
      });
    }
  }

  test("a replacement without a key is saved with a title typed afterwards", async ({ page, request }) => {
    const data = await notesTask(request);
    await page.goto(data.url);
    await openNotes(page);
    await editor(page).fill("Replacement");
    await expect(editor(page)).toHaveText("Replacement");
    await titleBox(page).fill("New title");
    await backToTask(page);
    await expect.poll(data.read).toMatchObject({ title: "New title", description: "Replacement" });
  });

  test("removing a pending picture keeps it out of the submitted text", async ({ page, request }) => {
    const data = await notesTask(request);
    const release = gate();
    const started = gate();
    await page.route("**/attachments", async route => {
      if (route.request().method() === "POST") { started.release(); await release.wait; }
      await route.continue();
    });
    await page.goto(data.url);
    await beginNotes(page);
    await sendFiles(page, "paste");
    await started.wait;
    await expect(editor(page).locator("img")).toBeVisible();
    await editor(page).getByText("Initial notes").click();
    await page.keyboard.press("Control+a");
    await expect.poll(() => page.evaluate(() => window.getSelection()?.toString().trim())).toBe("Initial notes");
    await page.keyboard.type("Words only");
    await expect(editor(page)).toHaveText("Words only");
    await expect(editor(page).locator("img")).toHaveCount(0);
    const uploaded = page.waitForResponse(r => r.request().method() === "POST" && r.url().endsWith("/attachments"));
    release.release();
    expect((await uploaded).ok()).toBe(true);
    await expect(textPage(page).getByTestId("task-text-status")).toHaveText("Saved in this browser");
    await backToTask(page);
    await expect.poll(async () => (await data.read()).description).toBe("Words only");
    await expect.poll(() => keptCopies(page, data.issue.id)).toBe(0);
  });

  test("a file dropped beside the text is attached, not opened", async ({ page, request }) => {
    const data = await notesTask(request);
    await page.goto(data.url);
    await beginNotes(page);
    expect(await sendFiles(page, "beside")).toBe(true);
    await expect.poll(async () => json(await request.get(`${data.path}/attachments`))).toHaveLength(1);
  });

  for (const open of [true, false]) {
    test(`a picture the server refuses says why, and the words are saved (page ${open ? "open" : "closed"})`, async ({ page, request }) => {
      const data = await notesTask(request);
      await page.goto(data.url);
      await beginNotes(page);
      const release = gate();
      await page.route("**/attachments", async route => {
        if (route.request().method() === "POST") await release.wait;
        await route.continue();
      });
      const refused = page.waitForResponse(r => r.request().method() === "POST" && r.url().endsWith("/attachments"));
      await sendFiles(page, "paste", 1, 11 * 1024 * 1024);
      await page.keyboard.type(" and more");
      const why = "Attachment is larger than the 10 MB limit";
      if (!open) await backToTask(page);
      release.release();
      expect((await refused).status()).toBe(422);
      if (open) {
        await expect(textPage(page).getByRole("alert")).toHaveText(why);
        await expect(textPage(page).getByTestId("task-text-status")).toHaveText("Saved in this browser");
        await expect(titleBox(page)).not.toHaveAttribute("aria-invalid", "true");
        await backToTask(page);
      } else {
        // Nobody has read it yet, so it waits on the card and is gone after the next look.
        await expect(card(page).getByRole("button", { name: why })).toBeVisible();
        await expect(card(page)).not.toContainText("Not saved");
        await openNotes(page);
        await expect(textPage(page).getByRole("alert")).toHaveText(why);
        await expect(textPage(page).getByTestId("task-text-status")).not.toHaveText("Not saved");
        await backToTask(page);
      }
      await expect.poll(async () => (await data.read()).description).toBe("Initial notes and more");
      await expect(card(page)).not.toContainText(/limit|Draft|Not saved/);
      await openNotes(page);
      await expect(editor(page)).toHaveText("Initial notes and more");
      await expect(textPage(page).getByRole("alert")).toHaveCount(0);
      await expect(textPage(page).getByTestId("task-text-status")).not.toHaveText("Not saved");
    });
  }

  test("an overlong draft stays local, explains why and waits for a correction", async ({ page, request }) => {
    const data = await notesTask(request);
    await page.goto(data.url);
    await beginNotes(page);
    let attempts = 0;
    page.on("request", r => { if (r.method() === "PATCH" && r.postDataJSON()?.description) attempts++; });
    await editor(page).fill("notes ".repeat(90_000));
    const answer = page.waitForResponse(r => r.request().method() === "PATCH" && r.status() >= 400);
    await backToTask(page);
    await answer;
    for (const title of ["Revised agenda", "Next agenda"]) {
      await data.change({ title });
      await expect(card(page)).toContainText(title);
    }
    await openNotes(page);
    await expect(editor(page)).toContainText("notes notes");
    await backToTask(page);
    await expect.soft(card(page)).toContainText(/too long|over the limit/i);
    expect.soft(attempts).toBe(1);
    await openNotes(page);
    await editor(page).click();
    await page.keyboard.press("Control+a");
    await page.keyboard.type("Short notes");
    await expect(editor(page)).toHaveText("Short notes");
    await backToTask(page);
    await expect.poll(async () => (await data.read()).description).toBe("Short notes");
    await expect.poll(() => keptCopies(page, data.issue.id)).toBe(0);
  });

  test("an undo while an old answer is out keeps retries for the next hand-in", async ({ page, request }) => {
    const data = await notesTask(request);
    await page.goto(data.url);
    await beginNotes(page);
    const arrived = gate();
    const release = gate();
    let attempts = 0;
    await page.route(`**${data.path}`, async route => {
      if (route.request().method() !== "PATCH") return route.continue();
      if (++attempts === 1) {
        const response = await route.fetch();
        expect(response.ok()).toBe(true);
        arrived.release();
        await release.wait;
        return route.fulfill({ response });
      }
      if (attempts === 2) return route.abort("connectionreset");
      await route.continue();
    });
    await page.keyboard.type(" first");
    await backToTask(page);
    await arrived.wait;
    await beginNotes(page);
    await page.keyboard.type(" again");
    await data.change({ description: "Colleague notes" });
    await expect(conflict(page)).toContainText("Colleague notes");
    await conflict(page).getByRole("button", { name: "Reload remote" }).click();
    await expect(editor(page)).toHaveText("Colleague notes");
    await titleBox(page).fill("Temporary");
    await backToTask(page);
    await openNotes(page);
    await titleBox(page).fill("Agenda");
    await expect.poll(() => keptCopies(page, data.issue.id)).toBe(0);
    await backToTask(page);
    await beginNotes(page);
    await page.keyboard.type(" continued");
    await backToTask(page);
    release.release();
    await expect.poll(data.read, { timeout: 25_000 }).toMatchObject({ title: "Agenda", description: "Colleague notes continued" });
    await expect.poll(() => keptCopies(page, data.issue.id)).toBe(0);
    expect(attempts).toBeGreaterThan(2);
  });

  test("a failed repeat after a crash cannot turn an earlier success into a conflict", async ({ page, context, request }) => {
    const data = await notesTask(request);
    await page.goto(data.url);
    await openNotes(page);
    const written = gate();
    const release = gate();
    await page.route(`**${data.path}`, async route => {
      if (route.request().method() !== "PATCH") return route.continue();
      expect((await route.fetch()).ok()).toBe(true);
      written.release();
      await release.wait;
    });
    await titleBox(page).fill("First");
    await backToTask(page);
    await written.wait;
    await openNotes(page);
    await titleBox(page).fill("Later");
    await editor(page).fill("Also changed");
    await expect.poll(() => keptCopies(page, data.issue.id)).toBe(2);
    const session = await context.newCDPSession(page);
    const crashed = page.waitForEvent("crash");
    void session.send("Page.crash").catch(() => {});
    await crashed;
    release.release();
    const next = await context.newPage();
    let repeats = 0;
    await next.route(`**${data.path}`, route => {
      const r = route.request();
      if (r.method() === "PATCH" && r.postDataJSON().title === "First" && ++repeats === 1) {
        return route.abort("connectionreset");
      }
      return route.continue();
    });
    await next.goto(data.url);
    await openNotes(next);
    await expect.poll(data.read, { timeout: 25_000 }).toMatchObject({ title: "Later", description: "Also changed" });
    expect(repeats).toBeGreaterThan(1);
    await expect(conflict(next)).toHaveCount(0);
    await expect.poll(() => keptCopies(next, data.issue.id)).toBe(0);
  });

  test("a repeatedly broken send does not hold back corrected words", async ({ page, request }) => {
    const data = await notesTask(request);
    await page.goto(data.url);
    const broken = gate();
    await page.route("**/api/issues/*", route => {
      const r = route.request();
      if (r.method() === "PATCH" && r.postDataJSON().title === "Broken") {
        broken.release();
        return route.abort("connectionreset");
      }
      return route.continue();
    });
    await openNotes(page);
    await titleBox(page).fill("Broken");
    await backToTask(page);
    await broken.wait;
    await openNotes(page);
    await titleBox(page).fill("Corrected");
    await backToTask(page);
    await expect.poll(async () => (await data.read()).title, { timeout: 25_000 }).toBe("Corrected");
  });

  for (const exit of ["another task", "task list"] as const) {
    test(`offline edits leave in one step: ${exit}`, async ({ page, context, request }) => {
      const data = await notesTask(request);
      const other = await json(await request.post(`/api/companies/${data.company.id}/issues`, {
        data: { title: "Other", status: "backlog" },
      }));
      const path = `/${data.company.issuePrefix}/issues` + (exit === "task list" ? "" : `/${other.identifier}`);
      await page.goto(data.url);
      await beginNotes(page);
      await context.setOffline(true);
      await page.keyboard.type(" offline");
      await titleBox(page).fill("New agenda");
      await page.evaluate(path => {
        history.pushState({ idx: 99 }, "", path);
        dispatchEvent(new PopStateEvent("popstate", { state: history.state }));
      }, path);
      await expect(textPage(page)).toHaveCount(0);
      await expect(page.getByTestId("task-title-card").filter({ hasText: "New agenda" })).toHaveCount(0);
      await context.setOffline(false);
      await expect.poll(data.read, { timeout: 25_000 }).toMatchObject({ title: "New agenda", description: "Initial notes offline" });
    });
  }

  test("the idle deadline also applies behind another tab", async ({ page, request, context }) => {
    const data = await notesTask(request);
    await page.clock.install();
    await page.goto(data.url);
    await beginNotes(page);
    await titleBox(page).fill("Idle agenda");
    const session = await context.newCDPSession(page);
    await session.send("Emulation.setFocusEmulationEnabled", { enabled: false });
    const front = await context.newPage();
    await front.bringToFront();
    await expect.poll(() => page.evaluate(() => document.hasFocus())).toBe(false);
    // Headless Chromium reports every window as visible. Give this tab
    // the visibility event that accompanies the real focus change.
    await page.evaluate(() => {
      Object.defineProperty(document, "visibilityState", { configurable: true, value: "hidden" });
      document.dispatchEvent(new Event("visibilitychange"));
    });
    await page.clock.fastForward(290_000);
    expect((await data.read()).title).toBe("Agenda");
    await page.clock.fastForward(11_000);
    await expect.poll(async () => (await data.read()).title).toBe("Idle agenda");
  });
});
