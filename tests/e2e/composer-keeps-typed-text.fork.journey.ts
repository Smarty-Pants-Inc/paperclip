import { expect, test, type APIRequestContext, type Page } from "@playwright/test";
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
