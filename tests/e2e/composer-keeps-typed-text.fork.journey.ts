import { expect, test, type APIRequestContext, type BrowserContext, type Page, type Request } from "@playwright/test";
import { json, send, setup } from "./agent-chat.shared";

// Ours. What a person types into the message box while something of theirs is still on its way to the server stays theirs.
test.setTimeout(120_000);

type Fixture = Awaited<ReturnType<typeof setup>>;
const SIZES = [["computer", { width: 1440, height: 900 }], ["phone", { width: 390, height: 844 }]] as const;

const box = (page: Page) => page.getByTestId("task-chat-composer-input").last().locator("[contenteditable],textarea").first();
/** The box as the person reads it: one entry for each line that holds text. */
const lines = async (page: Page) => (await box(page).innerText()).replaceAll("\u200b", "").split("\n").map(line => line.trim()).filter(Boolean);
const shot = async (page: Page, name: string) => { await page.screenshot({ path: test.info().outputPath(`${name}.png`) }); };

/** A slow line: requests like this one wait until the test lets them through to the server, or breaks the line. "refuse": the first
 * one reaches the server with a mode that doesn't exist, so that the real server refuses it. */
async function slowLine(page: Page, method: string, path: RegExp) {
  type How = "break" | "refuse" | undefined;
  let arrive!: () => void, open!: (how?: How) => void, refused = false;
  const underWay = new Promise<void>(resolve => { arrive = resolve; }), opened = new Promise<How>(resolve => { open = resolve; });
  await page.route(url => path.test(url.pathname), async route => {
    if (route.request().method() !== method) return route.fallback();
    arrive();
    const how = await opened, refuse = how === "refuse" && !refused;
    if (refuse) refused = true;
    await (how === "break" ? route.abort("connectionreset") : route.continue(refuse ? { postData: JSON.stringify({ workMode: "no-such-mode" }) } : undefined))
      .catch(() => {}); // The page that asked may be gone by now.
  });
  return { underWay, open };
}

const editing = (page: Page) => page.getByText("Editing queued message");
const queued = async (request: APIRequestContext, f: Fixture) => {
  const chat = await json(await request.get(f.chatPath));
  return (await json(await request.get(`/api/issues/${chat.id}/queued-comments`))).entries.map((entry: { comment: { body: string } }) => entry.comment.body);
};
/** A chat whose agent is still answering, with one message waiting for it. */
async function waitingMessage(page: Page, f: Fixture, text: string) {
  await page.goto(f.route);
  await expect(box(page)).toBeVisible({ timeout: 30_000 });
  await send(page, { action: "hold" });
  await expect(page.getByText("Provider is streaming and ready to stop.")).toBeVisible({ timeout: 60_000 });
  await send(page, text);
  await expect(page.getByRole("button", { name: "Edit message" })).toHaveCount(1, { timeout: 20_000 });
}
/** Two messages wait, for the server and on the page. A page that knows of one only saves an edit of it without a conflict. */
async function bothWaiting(page: Page, request: APIRequestContext, f: Fixture) {
  await expect.poll(async () => (await queued(request, f)).length, { timeout: 20_000 }).toBe(2);
  await expect(page.getByRole("button", { name: "Edit message" })).toHaveCount(2, { timeout: 20_000 });
}
async function edit(page: Page, was: string, becomes: string) {
  await page.getByTestId("task-chat-scroller").getByText(was).hover();
  await page.getByRole("button", { name: "Edit message" }).click();
  await expect(box(page)).toHaveText(was);
  await box(page).press("ControlOrMeta+a");
  await page.keyboard.type(becomes);
}
/** Saves the open edit over a slow line and puts the caret into the emptied box. */
async function saveSlowly(page: Page) {
  const saving = await slowLine(page, "PATCH", /\/queued-comments\/[^/]+$/);
  await page.getByRole("button", { name: "Save queued message" }).click();
  await saving.underWay;
  await expect(box(page)).toHaveText("");
  await box(page).click();
  return saving;
}

const sendButton = (page: Page) => page.getByTestId("task-chat-composer-send").last();
const open = async (page: Page, url: string) => { await page.goto(url); await expect(box(page)).toBeVisible({ timeout: 30_000 }); };
const reload = async (page: Page) => { await page.reload(); await expect(box(page)).toBeVisible({ timeout: 30_000 }); };
/** Looks at the Inbox and comes back. */
async function leaveAndReturn(page: Page) {
  await page.getByRole("link", { name: "Inbox" }).filter({ visible: true }).first().click();
  await expect(page.getByTestId("task-chat-composer-input")).toHaveCount(0);
  await page.goBack();
  await expect(box(page)).toBeVisible({ timeout: 30_000 });
}
/** A task of the person's own, and what the server has of it. */
async function ownTask(request: APIRequestContext, f: Fixture) {
  const task = await json(await request.post(`/api/companies/${f.company.id}/issues`, { data: { title: "Move the archive", status: "todo", assigneeUserId: "local-board" } }));
  return {
    url: `/${f.company.issuePrefix}/issues/${task.identifier}`,
    sent: async () => (await json(await request.get(`/api/issues/${task.id}/comments`)) as { body: string }[]).map(({ body }) => body),
    mode: async () => (await json(await request.get(`/api/issues/${task.id}`))).workMode as string,
  };
}
async function choosePlan(page: Page) {
  await page.getByTestId("task-chat-composer-add").last().click();
  await page.getByTestId("task-chat-composer-add-menu").getByText("Plan mode", { exact: true }).click();
  await expect(page.getByTestId("task-chat-composer-mode").last()).toBeVisible();
}
/** Sends the message in Plan mode over a slow line and types on. */
async function sendInPlanMode(page: Page, message: string, next = "") {
  await choosePlan(page);
  await box(page).click();
  await page.keyboard.type(message);
  const changing = await slowLine(page, "PATCH", /^\/api\/issues\/[^/]+$/);
  await sendButton(page).click();
  await changing.underWay;
  await expect(box(page)).toHaveText("");
  await box(page).click();
  await page.keyboard.type(next);
  return changing;
}

/** The person looks at the task in a second tab. */
async function secondTab(context: BrowserContext, viewport: { width: number; height: number }, url: string) {
  const tab = await context.newPage();
  await tab.setViewportSize(viewport);
  await open(tab, url);
  return tab;
}
async function typeAtEnd(page: Page, text: string) {
  await box(page).click();
  await page.keyboard.press("ControlOrMeta+End");
  await page.keyboard.type(text);
}
/** Types into the box and waits until the browser has the draft. */
async function typeAndStore(page: Page, text: string) {
  await typeAtEnd(page, text);
  await expect.poll(() => page.evaluate(end => Object.values(localStorage).some(value => value.endsWith(end)), text), { message: "the stored draft" }).toBe(true);
}
const csv = { name: "shelves.csv", mimeType: "text/csv", buffer: Buffer.from("shelf,boxes\nA,4\n") };
const attached = (page: Page) => page.getByTestId("task-chat-composer-attachments").getByText(csv.name);
async function attach(page: Page) {
  await page.locator('input[type="file"]').last().setInputFiles(csv);
  await expect(attached(page)).toBeVisible();
  await expect(sendButton(page)).toBeEnabled({ timeout: 15_000 });
}
/** The browser ends the page without a word to it. */
async function crash(page: Page) {
  const gone = page.waitForEvent("crash"), browser = await page.context().newCDPSession(page);
  browser.send("Page.crash").catch(() => {}); // A page that is gone doesn't answer.
  await gone;
}

for (const [size, viewport] of SIZES) {
  test.describe(size, () => {
    test.use({ viewport });

    test("a send confirmed after reload leaves the open edit and the next draft separate", async ({ page, request }) => {
      const f = await setup(request);
      let sending: Awaited<ReturnType<typeof slowLine>> | undefined;
      try {
        await waitingMessage(page, f, "Book the small room.");
        sending = await slowLine(page, "POST", /\/comments$/);
        await send(page, "Invite the team.");
        await sending.underWay;
        await box(page).click();
        await page.keyboard.type("Order lunch.");
        await edit(page, "Book the small room.", "Book the large room.");
        await page.reload();
        await expect(editing(page)).toBeVisible({ timeout: 30_000 });
        await expect(box(page)).toHaveText("Book the large room.");
        sending.open();
        await expect.poll(() => queued(request, f), { timeout: 20_000 }).toEqual(["Book the small room.", "Invite the team."]);
        await expect.poll(() => page.evaluate(() => Object.keys(sessionStorage).some(key => key.endsWith(":submission:v1")))).toBe(false);
        await expect(box(page)).toHaveText("Book the large room.");
        await page.getByRole("button", { name: "Cancel", exact: true }).click();
        await expect(box(page)).toHaveText("Order lunch.");
      } finally {
        sending?.open();
        await f.restore();
      }
    });

    test("a full browser store does not erase the text typed during a queued save", async ({ page, request }) => {
      const f = await setup(request);
      try {
        await waitingMessage(page, f, "Book the small room.");
        await box(page).fill("Ask about parking.");
        await edit(page, "Book the small room.", "Book the large room.");
        const saving = await saveSlowly(page);
        // Fill this chat's real tab storage, down to the last character.
        await page.evaluate(() => {
          let value = "";
          for (let size = 2 ** 22; size >= 1; size /= 2) {
            const next = value + "x".repeat(size);
            try {
              sessionStorage.setItem("filler", next);
              value = next;
            } catch (error) {
              if (!(error instanceof DOMException && error.name === "QuotaExceededError")) throw error;
            }
          }
        });
        const typed = "Order lunch for the team. ".repeat(16).trim();
        await page.keyboard.insertText(typed);
        await expect(box(page)).toHaveText(typed);
        saving.open();
        await expect(editing(page)).toHaveCount(0);
        expect(await queued(request, f)).toEqual(["Book the large room."]);
        await expect.poll(() => lines(page)).toEqual(["Ask about parking.", typed]);
        await page.evaluate(() => sessionStorage.removeItem("filler"));
        await page.reload();
        await expect.poll(() => lines(page)).toEqual(["Ask about parking.", typed]);
      } finally { await f.restore(); }
    });

    test("my task draft survives a reload while another tab is sending a message", async ({ page, request, context }) => {
      const f = await setup(request);
      const other = await context.newPage();
      const sending = await slowLine(page, "POST", /\/comments$/);
      try {
        const task = await json(await request.post(`/api/companies/${f.company.id}/issues`, {
          data: { title: "Organize lunch", status: "todo", assigneeUserId: "local-board" },
        }));
        for (const tab of [page, other]) {
          await tab.goto(`/${f.company.issuePrefix}/issues/${task.identifier}`);
          await expect(box(tab)).toBeVisible({ timeout: 30_000 });
        }
        await send(page, "Book the room.");
        await sending.underWay;
        await box(other).fill("Order lunch.");
        await other.reload();
        await expect(box(other)).toHaveText("Order lunch.");
        const comments = async () => (await json(await request.get(`/api/issues/${task.id}/comments`)))
          .map((comment: { body: string }) => comment.body);
        expect(await comments()).toEqual([]);
        sending.open();
        await expect.poll(comments).toEqual(["Book the room."]);
        await expect(box(page)).toHaveText("");
        await other.reload();
        await expect(box(other)).toHaveText("Order lunch.");
        expect(await comments()).toEqual(["Book the room."]);
      } finally {
        sending.open();
        await other.close();
        await f.restore();
      }
    });

    test("what I type while my edit of a waiting message is saved stays in the box, below my older draft", async ({ page, request }) => {
      const f = await setup(request);
      try {
        await waitingMessage(page, f, "Book the small room.");
        await box(page).click();
        await page.keyboard.type("Ask about parking.");
        await edit(page, "Book the small room.", "Book the large room.");
        const saving = await saveSlowly(page);
        await page.keyboard.type("Order lunch");
        await shot(page, `edit-${size}-1-typed-while-saving`);
        saving.open();

        await expect(editing(page)).toHaveCount(0, { timeout: 20_000 });
        expect(await queued(request, f)).toEqual(["Book the large room."]);
        await expect.poll(() => lines(page), { message: "the box after the save" }).toEqual(["Ask about parking.", "Order lunch"]);
        // They type on where they were.
        await page.keyboard.type(" for six.");
        const both = ["Ask about parking.", "Order lunch for six."];
        await expect.poll(() => lines(page)).toEqual(both);
        await shot(page, `edit-${size}-2-saved`);
        await page.reload();
        await expect(box(page)).toBeVisible({ timeout: 30_000 });
        await expect.poll(() => lines(page), { message: "the box after a reload" }).toEqual(both);

        // Nothing typed during the save: the older draft comes back alone.
        await edit(page, "Book the large room.", "Book the hall.");
        await page.getByRole("button", { name: "Save queued message" }).click();
        await expect(editing(page)).toHaveCount(0, { timeout: 20_000 });
        expect(await queued(request, f)).toEqual(["Book the hall."]);
        await expect.poll(() => lines(page)).toEqual(both);
      } finally { await f.restore(); }
    });

    test("what I type while my edit is saved is still there when I open the Inbox and come back before the save is done", async ({ page, request }) => {
      const f = await setup(request);
      try {
        await waitingMessage(page, f, "Book the small room.");
        await box(page).click();
        await page.keyboard.type("Ask about parking.");
        await edit(page, "Book the small room.", "Book the large room.");
        const saving = await saveSlowly(page);
        await page.keyboard.type("Order lunch");
        await page.getByRole("link", { name: /^Inbox/ }).first().click();
        await expect(page.getByTestId("task-chat-composer-input")).toHaveCount(0, { timeout: 20_000 });
        await page.goBack();

        // Not saved yet: the edit is still open, with its own text alone.
        await expect(editing(page)).toBeVisible({ timeout: 30_000 });
        await expect.poll(() => lines(page), { message: "the edit after coming back" }).toEqual(["Book the large room."]);
        saving.open();
        await expect(editing(page)).toHaveCount(0, { timeout: 20_000 });
        expect(await queued(request, f)).toEqual(["Book the large room."]);
        const both = ["Ask about parking.", "Order lunch"];
        await expect.poll(() => lines(page), { message: "the box after the save" }).toEqual(both);
        await page.reload();
        await expect(box(page)).toBeVisible({ timeout: 30_000 });
        await expect.poll(() => lines(page), { message: "the box after a reload" }).toEqual(both);
      } finally { await f.restore(); }
    });

    test("a reload before the save of my edit is done loses nothing I typed and keeps it only once", async ({ page, request }) => {
      const f = await setup(request);
      try {
        await waitingMessage(page, f, "Book the small room.");
        await box(page).click();
        await page.keyboard.type("Ask about parking.");
        await edit(page, "Book the small room.", "Book the large room.");
        const saving = await saveSlowly(page);
        await page.keyboard.type("Order lunch");
        await page.reload();
        saving.open();

        // The reload breaks the save off, so the edit is open again and the person saves once more.
        await expect(editing(page)).toBeVisible({ timeout: 30_000 });
        await expect.poll(async () => (await lines(page))[0], { message: "the edit after the reload" }).toBe("Book the large room.");
        await page.getByRole("button", { name: "Save queued message" }).click();
        await expect(editing(page)).toHaveCount(0, { timeout: 20_000 });
        // What was typed since may stand with the edit or with the draft, but in one of them only.
        await expect.poll(async () => [...(await queued(request, f)).join("\n").split("\n").filter(Boolean), ...await lines(page)].sort())
          .toEqual(["Ask about parking.", "Book the large room.", "Order lunch"]);
      } finally { await f.restore(); }
    });

    test("what I type while my edit is saved stays when I open another waiting message meanwhile", async ({ page, request }) => {
      const f = await setup(request);
      try {
        await waitingMessage(page, f, "Book the small room.");
        await send(page, "Invite the team.");
        await bothWaiting(page, request, f);
        await box(page).click();
        await page.keyboard.type("Ask about parking.");
        await page.getByTestId("task-chat-scroller").getByText("Book the small room.").hover();
        await page.getByRole("button", { name: "Edit message" }).first().click();
        await expect(box(page)).toHaveText("Book the small room.");
        await box(page).press("ControlOrMeta+a");
        await page.keyboard.type("Book the large room.");
        const saving = await saveSlowly(page);
        await page.keyboard.type("Order lunch");
        await page.getByTestId("task-chat-scroller").getByText("Invite the team.").hover();
        await page.getByRole("button", { name: "Edit message" }).last().click();
        await expect(box(page)).toHaveText("Invite the team.");
        saving.open();
        await expect.poll(() => queued(request, f), { timeout: 20_000 }).toEqual(["Book the large room.", "Invite the team."]);
        await page.getByRole("button", { name: "Cancel", exact: true }).click();
        await expect(editing(page)).toHaveCount(0);
        await expect.poll(() => lines(page)).toEqual(["Ask about parking.", "Order lunch"]);
      } finally { await f.restore(); }
    });

    for (const end of ["breaks off", "is refused, because somebody else changed the queue"] as const) {
      test(`an edit I open again is not doubled when its first save ${end}`, async ({ page, request }) => {
        const f = await setup(request);
        try {
          await waitingMessage(page, f, "Book the small room.");
          await send(page, "Invite the team.");
          await bothWaiting(page, request, f);
          const open = async (message: "first" | "last", text: string) => {
            await page.getByTestId("task-chat-scroller").getByText(text).last().hover();
            await page.getByRole("button", { name: "Edit message" })[message]().click();
          };
          const path = `/api/issues/${(await json(await request.get(f.chatPath))).id}/queued-comments`;
          const queue = await json(await request.get(path));
          await open("first", "Book the small room.");
          await expect(box(page)).toHaveText("Book the small room.");
          await box(page).press("ControlOrMeta+a");
          await page.keyboard.type("Book the large room.");
          const saving = await saveSlowly(page);
          await open("last", "Invite the team.");
          await expect(box(page)).toHaveText("Invite the team.");
          await open("first", "Book the");
          await expect(box(page)).toHaveText(/^Book the/);
          await box(page).press("ControlOrMeta+a");
          await page.keyboard.type("Book the large room.");

          const isSave = (sent: Request) => sent.method() === "PATCH";
          const answered = end === "breaks off" ? page.waitForEvent("requestfailed", isSave) : page.waitForEvent("requestfinished", isSave);
          if (end !== "breaks off")
            await json(await request.patch(`${path}/${queue.entries[1].comment.id}`, { data: { queueId: queue.queueId, revision: queue.revision, body: "Invite everybody." } }));
          saving.open(end === "breaks off" ? "break" : undefined);
          await answered;
          await expect(page.getByTestId("task-chat-queued-edit-error")).toBeVisible({ timeout: 20_000 });
          expect(await lines(page), "the edit after the failure").toEqual(["Book the large room."]);
          await page.reload();
          await expect(editing(page)).toBeVisible({ timeout: 30_000 });
          await expect.poll(() => lines(page), { message: "the edit after a reload" }).toEqual(["Book the large room."]);
          await page.unrouteAll({ behavior: "ignoreErrors" });
          await page.getByRole("button", { name: "Save queued message" }).click();
          await expect.poll(async () => (await queued(request, f))[0], { timeout: 20_000 }).toBe("Book the large room.");
        } finally { await f.restore(); }
      });
    }

    test("somebody else changed the message while my edit was saved: I am warned, and keep my edit, what I typed since and my draft", async ({ page, request }) => {
      const f = await setup(request);
      try {
        await waitingMessage(page, f, "Book the small room.");
        await box(page).click();
        await page.keyboard.type("Ask about parking.");
        await edit(page, "Book the small room.", "Book the large room.");
        const path = `/api/issues/${(await json(await request.get(f.chatPath))).id}/queued-comments`;
        const queue = await json(await request.get(path));
        const saving = await saveSlowly(page);
        await page.keyboard.type("Order lunch");
        await json(await request.patch(`${path}/${queue.entries[0].comment.id}`, { data: { queueId: queue.queueId, revision: queue.revision, body: "Book the hall." } }));
        saving.open();
        const warning = page.getByTestId("task-chat-queued-edit-error");
        await expect(warning).toContainText("The queue changed", { timeout: 20_000 });
        await expect.poll(() => lines(page), { message: "the box with the warning" }).toEqual(["Book the large room.", "Order lunch"]);
        expect(await queued(request, f)).toEqual(["Book the hall."]);

        // Text and warning both survive a reload, and the next save goes through.
        await page.reload();
        await expect(warning).toContainText("The queue changed", { timeout: 30_000 });
        await expect.poll(() => lines(page), { message: "the edit after a reload" }).toEqual(["Book the large room.", "Order lunch"]);
        await page.getByRole("button", { name: "Save queued message" }).click();
        await expect(editing(page)).toHaveCount(0, { timeout: 20_000 });
        expect(await queued(request, f)).toEqual(["Book the large room.\n\nOrder lunch"]);
        await expect.poll(() => lines(page), { message: "the older draft, once" }).toEqual(["Ask about parking."]);
      } finally { await f.restore(); }
    });

    test("I type on at the start of my new text after the save, also when my older draft begins with an empty line", async ({ page, request }) => {
      const f = await setup(request);
      try {
        await waitingMessage(page, f, "Book the small room.");
        await box(page).click();
        await page.keyboard.type("Ask about parking.");
        // The editor hears of a moved caret by this event. Shift+Enter before it would break the line at the end.
        const caret = await page.evaluateHandle(() => ({ atStart: new Promise<void>(resolve => {
          const moved = () => {
            if (document.getSelection()?.anchorOffset !== 0) return;
            document.removeEventListener("selectionchange", moved);
            resolve();
          };
          document.addEventListener("selectionchange", moved);
        }) }));
        await page.keyboard.press("Home");
        await caret.evaluate(({ atStart }) => atStart);
        await page.keyboard.press("Shift+Enter");
        await expect.poll(async () => (await box(page).innerText()).replaceAll("\u200b", ""), { message: "the older draft" }).toMatch(/^\s*\n\s*Ask about parking\.$/);
        await edit(page, "Book the small room.", "Book the large room.");
        const saving = await saveSlowly(page);
        await page.keyboard.type("order lunch");
        await page.keyboard.press("Home");
        saving.open();
        await expect(editing(page)).toHaveCount(0, { timeout: 20_000 });
        await expect.poll(() => lines(page), { message: "the box after the save" }).toEqual(["Ask about parking.", "order lunch"]);
        await page.keyboard.type("Please ");
        await expect.poll(() => lines(page), { message: "the box with what I typed on" }).toEqual(["Ask about parking.", "Please order lunch"]);
      } finally { await f.restore(); }
    });

    for (const [end, above] of [["done", "Ask about parking."], ["refused by a broken line", "Book the large room."]] as const) {
      test(`a word I am in the middle of on a phone keyboard is not doubled when the save is ${end}`, async ({ page, request }) => {
        const f = await setup(request);
        try {
          await waitingMessage(page, f, "Book the small room.");
          await box(page).click();
          await page.keyboard.type("Ask about parking.");
          await edit(page, "Book the small room.", "Book the large room.");
          const saving = await saveSlowly(page);
          await page.keyboard.type("Order ");
          // A phone keyboard hands over the unfinished word again with each letter, until the word is done.
          const keyboard = await page.context().newCDPSession(page);
          const compose = (text: string) => keyboard.send("Input.imeSetComposition", { text, selectionStart: text.length, selectionEnd: text.length });
          for (const part of ["l", "lu", "lun"]) await compose(part);
          await expect.poll(() => lines(page)).toEqual(["Order lun"]);

          if (end === "done") {
            saving.open();
            await expect(editing(page)).toHaveCount(0, { timeout: 20_000 });
          } else {
            saving.open("break");
            await expect(page.getByTestId("task-chat-queued-edit-error")).toBeVisible({ timeout: 20_000 });
          }
          await expect.poll(() => lines(page), { message: "the box with half a word" }).toEqual([above, "Order lun"]);
          for (const part of ["lunc", "lunch"]) await compose(part);
          await keyboard.send("Input.insertText", { text: "lunch" });
          await page.keyboard.type(" for six.");
          await expect.poll(() => lines(page), { message: "the box with the whole word" }).toEqual([above, "Order lunch for six."]);
        } finally { await f.restore(); }
      });
    }

    test("a message sent in Plan mode is back in the box, unsent, when the page reloads before the mode has changed", async ({ page, request }) => {
      const f = await setup(request);
      try {
        const task = await ownTask(request, f);
        await open(page, task.url);
        await sendInPlanMode(page, "Plan the move of the archive.", "Then name a date.");
        await shot(page, `mode-${size}-1-sent-mode-under-way`);
        await reload(page);
        await expect.poll(() => lines(page), { message: "the box after the reload" }).toEqual(["Plan the move of the archive.", "Then name a date."]);
        await expect(page.getByTestId("pending-send-notice")).toHaveCount(0);
        await shot(page, `mode-${size}-2-reloaded`);
        expect(await task.sent(), "nothing was sent").toEqual([]);

        // Sent again, it arrives once and in Plan mode, and the box is empty for good.
        const again = await sendInPlanMode(page, "");
        again.open();
        const message = "Plan the move of the archive.\n\nThen name a date.";
        await expect.poll(task.sent, { timeout: 20_000 }).toEqual([message]);
        expect(await task.mode()).toBe("planning");
        await reload(page);
        await expect(page.getByTestId("task-chat-scroller").getByText("Plan the move of the archive.")).toBeVisible({ timeout: 30_000 });
        await expect(box(page)).toHaveText("");
        expect(await task.sent()).toEqual([message]);
        await shot(page, `mode-${size}-3-sent`);
      } finally { await f.restore(); }
    });

    test("while the mode of a message changes, neither a second tab nor the box I come back to offers it as unsent", async ({ page, context, request }) => {
      const f = await setup(request);
      try {
        const task = await ownTask(request, f);
        await open(page, task.url);
        const changing = await sendInPlanMode(page, "Plan the move of the archive.");
        const tab = await secondTab(context, viewport, task.url);
        await expect(box(tab)).toHaveText("");
        await expect(tab.getByTestId("pending-send-notice")).toHaveCount(0);
        await expect(sendButton(tab)).toBeDisabled();
        await shot(tab, `tab-${size}-1-mode-under-way`);
        await leaveAndReturn(page);
        await expect(box(page)).toHaveText("");
        await expect(page.getByTestId("pending-send-notice")).toHaveCount(0);

        changing.open();
        await expect.poll(task.sent, { timeout: 20_000 }).toEqual(["Plan the move of the archive."]);
        expect(await task.mode()).toBe("planning");
        for (const each of [tab, page]) {
          await expect(each.getByTestId("task-chat-scroller").getByText("Plan the move of the archive.")).toBeVisible({ timeout: 30_000 });
          await expect(box(each)).toHaveText("");
          await reload(each);
          await expect(each.getByTestId("task-chat-scroller").getByText("Plan the move of the archive.")).toBeVisible({ timeout: 30_000 });
          await expect(box(each)).toHaveText("");
        }
        await shot(tab, `tab-${size}-2-arrived`);
        expect(await task.sent()).toEqual(["Plan the move of the archive."]);
      } finally { await f.restore(); }
    });

    test("my next text stays whole when I open and delete a waiting message, leave and come back while the mode changes", async ({ page, request }) => {
      const f = await setup(request);
      try {
        await waitingMessage(page, f, "Book the small room.");
        const next = "Then name a date for the whole team.", changing = await sendInPlanMode(page, "Plan the move.", next);
        await page.getByTestId("task-chat-scroller").getByText("Book the small room.").hover();
        await page.getByRole("button", { name: "Edit message" }).click();
        await expect(box(page)).toHaveText("Book the small room.");
        await page.getByRole("button", { name: "Delete message" }).first().click();
        await expect(editing(page)).toHaveCount(0, { timeout: 20_000 });
        await expect.poll(() => lines(page)).toEqual([next]);
        await leaveAndReturn(page);
        await expect.poll(() => lines(page), { message: "the box I come back to" }).toEqual([next]);

        changing.open();
        await expect.poll(() => queued(request, f), { timeout: 20_000 }).toEqual(["Plan the move."]);
        await expect(page.getByTestId("task-chat-scroller").getByText("Plan the move.")).toBeVisible({ timeout: 20_000 });
        await expect.poll(() => lines(page), { message: "the box after the message arrived" }).toEqual([next]);
        await reload(page);
        await expect(page.getByTestId("task-chat-scroller").getByText("Plan the move.")).toBeVisible({ timeout: 30_000 });
        await expect.poll(() => lines(page), { message: "the box after a reload" }).toEqual([next]);
      } finally { await f.restore(); }
    });

    test("when the server refuses the mode while I am away, the message is back in the box and can be sent", async ({ page, request }) => {
      const f = await setup(request);
      try {
        const task = await ownTask(request, f);
        await open(page, task.url);
        const changing = await sendInPlanMode(page, "Plan the move of the archive.", "Then name a date.");
        await leaveAndReturn(page);
        changing.open("refuse");
        const both = ["Plan the move of the archive.", "Then name a date."];
        await expect.poll(() => lines(page), { message: "the box after the refusal", timeout: 20_000 }).toEqual(both);
        await expect(page.getByTestId("pending-send-notice")).toHaveCount(0);
        await expect(page.getByTestId("task-chat-composer-mode").last()).toHaveText(/Plan/);
        await expect(sendButton(page)).toBeEnabled();
        await shot(page, `refused-${size}`);
        expect(await task.sent(), "nothing was sent").toEqual([]);
        await sendButton(page).click();
        await expect.poll(task.sent, { timeout: 20_000 }).toEqual([both.join("\n\n")]);
        expect(await task.mode()).toBe("planning");
        await expect(box(page)).toHaveText("");
      } finally { await f.restore(); }
    });

    test("a file sent alone in Plan mode is back after a reload, and my next text starts at the top of the box", async ({ page, request }) => {
      const f = await setup(request);
      try {
        const task = await ownTask(request, f);
        await open(page, task.url);
        await attach(page);
        await sendInPlanMode(page, "", "Then name a date.");
        await reload(page);
        await expect(attached(page)).toBeVisible();
        await expect.poll(() => box(page).innerText(), { message: "the box after the reload" }).toMatch(/^Then name a date\.\s*$/);
        expect(await task.sent(), "nothing was sent").toEqual([]);
      } finally { await f.restore(); }
    });

    test("the message and my next text are both there when I reload with a waiting message open for editing", async ({ page, request }) => {
      const f = await setup(request);
      try {
        await waitingMessage(page, f, "Book the small room.");
        await sendInPlanMode(page, "Plan the move.", "Then name a date.");
        await page.getByTestId("task-chat-scroller").getByText("Book the small room.").hover();
        await page.getByRole("button", { name: "Edit message" }).click();
        await expect(box(page)).toHaveText("Book the small room.");
        await reload(page);
        await expect(editing(page)).toBeVisible({ timeout: 30_000 });
        await page.getByRole("button", { name: "Cancel" }).click();
        await expect(editing(page)).toHaveCount(0);
        await expect.poll(() => lines(page), { message: "the box after Cancel" }).toEqual(["Plan the move.", "Then name a date."]);
        expect(await queued(request, f), "nothing was sent").toEqual(["Book the small room."]);
      } finally { await f.restore(); }
    });

    for (const [file, more] of [[false, " soon."], [false, ""], [true, ""]] as const) {
      const message = file ? "a message with a file" : "a message";

      test(`while the mode of ${message} changes, what I save in a second tab stays, once, when I ${more ? "type on here and " : ""}reload`, async ({ page, context, request }) => {
        const f = await setup(request);
        try {
          const task = await ownTask(request, f);
          await open(page, task.url);
          if (file) await attach(page);
          await sendInPlanMode(page, "Plan the move.", "Then name a date");
          const tab = await secondTab(context, viewport, task.url);
          await typeAndStore(tab, " on Friday.");
          await shot(tab, `second-${size}-${file}-1-other-tab`);
          const offered = await attached(tab).count();
          await tab.close();
          await typeAtEnd(page, more);
          for (const time of ["a reload", "another reload"]) {
            await reload(page);
            await expect.poll(() => lines(page), { message: `the box after ${time}` }).toEqual(["Plan the move.", `Then name a date${more}`, "on Friday."]);
            await expect(attached(page)).toHaveCount(file ? 1 : 0);
          }
          await shot(page, `second-${size}-${file}-2-reloaded`);
          expect(await task.sent(), "nothing was sent").toEqual([]);
          expect(offered, "the file in the second tab").toBe(0);
        } finally { await f.restore(); }
      });
    }

    for (const file of [false, true]) {
      test(`${file ? "a message with a file" : "a message"} and my next text are back when the page dies before the mode has changed`, async ({ page, context, request }) => {
        const f = await setup(request);
        try {
          const task = await ownTask(request, f);
          await open(page, task.url);
          if (file) await attach(page);
          await sendInPlanMode(page, "Plan the move.", "Then name a date.");
          await crash(page);
          const again = await secondTab(context, viewport, task.url);
          await expect.poll(() => lines(again), { message: "the box after the page died" }).toEqual(["Plan the move.", "Then name a date."]);
          await expect(attached(again)).toHaveCount(file ? 1 : 0);
          await shot(again, `died-${size}-${file}`);
          expect(await task.sent(), "nothing was sent").toEqual([]);
        } finally { await f.restore(); }
      });
    }

    for (const staysOpen of [false, true]) {
      test(`what I save in a second tab while the mode changes outlives the arrival of my message${staysOpen ? ", and is mine to send there" : ""}`, async ({ page, context, request }) => {
        const f = await setup(request);
        try {
          const task = await ownTask(request, f);
          await open(page, task.url);
          const changing = await sendInPlanMode(page, "Plan the move.", "Then name a date.");
          const tab = await secondTab(context, viewport, task.url);
          await typeAndStore(tab, "Do not lose me.");
          if (!staysOpen) await tab.close();
          changing.open();
          await expect.poll(task.sent, { timeout: 20_000 }).toEqual(["Plan the move."]);
          await expect(page.getByTestId("pending-send-notice")).toHaveCount(0);
          await expect(sendButton(page)).toBeEnabled();
          await expect.poll(() => lines(page), { message: "the box after the message arrived" }).toEqual(["Then name a date."]);
          if (staysOpen) {
            await expect.poll(() => lines(tab)).toEqual(["Do not lose me."]);
            await sendButton(tab).click();
            await expect.poll(async () => (await task.sent()).sort(), { timeout: 20_000 }).toEqual(["Do not lose me.", "Plan the move."]);
            await expect(box(tab)).toHaveText("");
            // While a send is on its way, no other tab can store a draft, with or without a change of mode. That's not the subject here.
            await expect.poll(() => tab.evaluate(() => Object.keys(localStorage).filter(key => key.endsWith(":submission:v1")))).toEqual([]);
          }
          await reload(page);
          await expect.poll(() => lines(page), { message: "the box after a reload" }).toEqual([...staysOpen ? [] : ["Do not lose me."], "Then name a date."]);
          expect(await task.sent()).toHaveLength(staysOpen ? 2 : 1);
        } finally { await f.restore(); }
      });
    }

    test("when I send another message from a second tab while the mode changes, the first one and my next text are back in the box", async ({ page, context, request }) => {
      const f = await setup(request);
      try {
        const task = await ownTask(request, f);
        await open(page, task.url);
        const changing = await sendInPlanMode(page, "Plan the move.", "Then name a date.");
        const tab = await secondTab(context, viewport, task.url);
        const posting = await slowLine(tab, "POST", /^\/api\/issues\/[^/]+\/comments$/);
        await typeAtEnd(tab, "Order boxes.");
        await sendButton(tab).click();
        await posting.underWay;
        const changed = page.waitForResponse(answer => answer.request().method() === "PATCH");
        changing.open();
        await changed;
        posting.open();
        await expect.poll(() => lines(page), { message: "the box of the first tab", timeout: 20_000 }).toEqual(["Plan the move.", "Then name a date."]);
        await expect.poll(task.sent, { timeout: 20_000 }).toEqual(["Order boxes."]);
        await reload(page);
        await expect.poll(() => lines(page), { message: "the box after a reload" }).toEqual(["Plan the move.", "Then name a date."]);
        expect(await task.sent()).toEqual(["Order boxes."]);
      } finally { await f.restore(); }
    });

    test("a second tab that was open before I sent takes nothing away when it closes, and brings nothing back twice", async ({ page, context, request }) => {
      const f = await setup(request);
      try {
        const task = await ownTask(request, f);
        await open(page, task.url);
        const empty = await secondTab(context, viewport, task.url);
        await typeAndStore(page, "Plan the move.");
        const same = await secondTab(context, viewport, task.url);
        await expect(box(same)).toHaveText("Plan the move.");
        await sendInPlanMode(page, "", "Then name a date.");
        await same.close({ runBeforeUnload: true });
        await empty.close({ runBeforeUnload: true });
        await reload(page);
        await expect.poll(() => lines(page), { message: "the box after the reload" }).toEqual(["Plan the move.", "Then name a date."]);
        expect(await task.sent(), "nothing was sent").toEqual([]);
      } finally { await f.restore(); }
    });

    test("an edit that is open while my message in Plan mode arrives: my next text is there after it, and the sent file is not", async ({ page, request }) => {
      const f = await setup(request);
      try {
        await waitingMessage(page, f, "Book the small room.");
        await attach(page);
        const changing = await sendInPlanMode(page, "Plan the move.", "Then name a date.");
        await edit(page, "Book the small room.", "Book the large room.");
        changing.open();
        await expect.poll(async () => (await queued(request, f)).length, { timeout: 20_000 }).toBe(2);
        await expect.poll(() => lines(page), { message: "the edit after the message arrived" }).toEqual(["Book the large room."]);
        await expect.poll(() => page.evaluate(() => Object.keys(sessionStorage).filter(key => key.endsWith(":submission:v1")))).toEqual([]);
        await reload(page);
        await expect(editing(page)).toBeVisible({ timeout: 30_000 });
        await expect.poll(() => lines(page), { message: "the edit after a reload" }).toEqual(["Book the large room."]);
        await page.getByRole("button", { name: "Cancel", exact: true }).click();
        await expect(editing(page)).toHaveCount(0);
        await expect.poll(() => lines(page), { message: "the box after Cancel" }).toEqual(["Then name a date."]);
        await expect(attached(page)).toHaveCount(0);
      } finally { await f.restore(); }
    });

    test("an edit I save after coming back, while the mode changes: all I typed is there, and the sent message is not offered again", async ({ page, request }) => {
      const f = await setup(request);
      try {
        await waitingMessage(page, f, "Book the small room.");
        const changing = await sendInPlanMode(page, "Plan the move.", "Then name a date.");
        await leaveAndReturn(page);
        await expect.poll(() => lines(page)).toEqual(["Then name a date."]);
        await edit(page, "Book the small room.", "Book the large room.");
        const saving = await saveSlowly(page);
        await page.keyboard.type("Order lunch.");
        const posting = await slowLine(page, "POST", /^\/api\/issues\/[^/]+\/comments$/);
        changing.open();
        await posting.underWay;
        saving.open();
        await expect(editing(page)).toHaveCount(0, { timeout: 20_000 });
        await expect.poll(() => lines(page), { message: "the box while the message is on its way" }).toEqual(["Then name a date.", "Order lunch."]);
        posting.open();
        await expect.poll(() => queued(request, f), { timeout: 20_000 }).toEqual(["Book the large room.", "Plan the move."]);
        await expect.poll(() => lines(page), { message: "the box after the message arrived" }).toEqual(["Then name a date.", "Order lunch."]);
        await reload(page);
        await expect.poll(() => lines(page), { message: "the box after a reload" }).toEqual(["Then name a date.", "Order lunch."]);
      } finally { await f.restore(); }
    });

    for (const what of ["mode", "message"] as const) {
      test(`when the server refuses the ${what} while I edit a waiting message, the edit stays as I wrote it and the message is back behind it`, async ({ page, request }) => {
        const f = await setup(request);
        try {
          await waitingMessage(page, f, "Book the small room.");
          const posting = what === "message" ? await slowLine(page, "POST", /^\/api\/issues\/[^/]+\/comments$/) : null;
          const changing = await sendInPlanMode(page, "Plan the move.", "Then name a date.");
          await edit(page, "Book the small room.", "Book the large room.");
          const refused = page.waitForResponse(answer => answer.status() === 400);
          changing.open(posting ? undefined : "refuse");
          posting?.open("refuse");
          await refused;
          await expect(page.getByRole("button", { name: "Save queued message" })).toBeEnabled();
          expect(await lines(page), "the edit after the refusal").toEqual(["Book the large room."]);
          await page.getByRole("button", { name: "Save queued message" }).click();
          await expect(editing(page)).toHaveCount(0, { timeout: 20_000 });
          expect(await queued(request, f)).toEqual(["Book the large room."]);
          await expect.poll(() => lines(page), { message: "the box after the edit" }).toEqual(["Plan the move.", "Then name a date."]);
          await reload(page);
          await expect.poll(() => lines(page), { message: "the box after a reload" }).toEqual(["Plan the move.", "Then name a date."]);
        } finally { await f.restore(); }
      });
    }
  });
}
