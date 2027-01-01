import { expect, test, type APIRequestContext, type Page, type Request } from "@playwright/test";
import { json, send, setup } from "./agent-chat.shared";

// Ours. What a person types into the message box while something of theirs is still on its way to the server stays theirs.
test.setTimeout(120_000);

type Fixture = Awaited<ReturnType<typeof setup>>;
const SIZES = [["computer", { width: 1440, height: 900 }], ["phone", { width: 390, height: 844 }]] as const;

const box = (page: Page) => page.getByTestId("task-chat-composer-input").last().locator("[contenteditable],textarea").first();
/** The box as the person reads it: one entry for each line that holds text. */
const lines = async (page: Page) => (await box(page).innerText()).replaceAll("\u200b", "").split("\n").map(line => line.trim()).filter(Boolean);
const shot = async (page: Page, name: string) => { await page.screenshot({ path: test.info().outputPath(`${name}.png`) }); };

/** A slow line: requests like this one wait until the test lets them through to the server, or breaks the line. */
async function slowLine(page: Page, method: string, path: RegExp) {
  let arrive!: () => void, open!: (how?: "break") => void;
  const underWay = new Promise<void>(resolve => { arrive = resolve; }), opened = new Promise<"break" | undefined>(resolve => { open = resolve; });
  await page.route(url => path.test(url.pathname), async route => {
    if (route.request().method() !== method) return route.fallback();
    arrive();
    const how = await opened;
    await (how === "break" ? route.abort("connectionreset") : route.continue()).catch(() => {}); // The page that asked may be gone by now.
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
        await page.keyboard.press("Home");
        await page.keyboard.press("Shift+Enter");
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
  });
}
