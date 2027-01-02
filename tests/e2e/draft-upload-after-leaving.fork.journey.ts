import { expect, test, type Page } from "@playwright/test";
import { setup } from "./agent-chat.shared";

test.setTimeout(150_000);

const box = (page: Page) => page.getByTestId("task-chat-composer-input").last().locator('[contenteditable="true"],textarea').first();
const files = (page: Page) => page.getByTestId("task-chat-composer-attachments");

async function holdPost(page: Page, path = /\/attachments$/) {
  let release!: () => void;
  const held = new Promise<void>(resolve => { release = resolve; });
  let arrived!: () => void;
  const started = new Promise<void>(resolve => { arrived = resolve; });
  await page.route(path, async route => {
    if (route.request().method() !== "POST") return route.continue();
    arrived();
    await held;
    await route.continue();
  });
  return { release, started };
}

for (const back of ["after the upload ended", "before the upload ended"]) {
  test(`a file whose upload ends while the person is on another page is in the draft they left (back ${back})`, async ({ page, request }) => {
    const f = await setup(request);
    try {
      await page.goto(f.route);
      await box(page).click();
      await box(page).pressSequentially("Please read this.");
      const upload = await holdPost(page);
      await page.locator('input[type="file"]').last().setInputFiles({ name: "offer.txt", mimeType: "text/plain", buffer: Buffer.from("made-up offer") });
      await upload.started;
      await expect(files(page)).toContainText("offer.txt");
      await page.getByRole("navigation", { name: "Workspace navigation" }).getByRole("link", { name: /^Inbox/ }).click();
      await expect(box(page)).toHaveCount(0);
      const saved = page.waitForResponse(response => response.request().method() === "POST" && /\/attachments$/.test(response.url()));
      if (back === "after the upload ended") {
        upload.release();
        expect((await saved).ok()).toBe(true);
        await page.waitForTimeout(500);
        await page.goBack();
        await expect(box(page)).toContainText("Please read this.");
      } else {
        await page.goBack();
        await expect(box(page)).toContainText("Please read this.");
        upload.release();
        expect((await saved).ok()).toBe(true);
      }
      await expect(files(page)).toContainText("offer.txt", { timeout: 10_000 });
      // It is saved with the draft, once, and goes out with the message.
      await page.reload();
      await expect(files(page).getByText("offer.txt")).toHaveCount(1, { timeout: 20_000 });
      const posted = page.waitForRequest(sent => sent.method() === "POST" && /\/(comments|messages)$/.test(sent.url()));
      await page.getByTestId("task-chat-composer-send").last().click();
      expect((await posted).postDataJSON().attachmentIds).toHaveLength(1);
    } finally {
      await f.restore();
    }
  });
}

for (const name of ["wrong.txt", "wrong.png"]) test(`a removed upload stays out of the draft and send (${name})`, async ({ page, request }) => {
  const f = await setup(request);
  try {
    await page.goto(f.route);
    await box(page).click();
    await box(page).pressSequentially("No file after all.");
    const upload = await holdPost(page);
    const picture = name.endsWith(".png");
    await page.locator('input[type="file"]').last().setInputFiles(picture
      ? { name, mimeType: "image/png", buffer: await page.screenshot() }
      : { name, mimeType: "text/plain", buffer: Buffer.from("made-up") });
    await upload.started;
    const group = picture ? page.getByTestId("task-chat-composer-images") : files(page);
    await group.getByRole("button", { name: `Remove ${name}` }).click();
    await expect(group).toHaveCount(0);
    await page.getByRole("navigation", { name: "Workspace navigation" }).getByRole("link", { name: /^Inbox/ }).click();
    await expect(box(page)).toHaveCount(0);
    const saved = page.waitForResponse(response => response.request().method() === "POST" && /\/attachments$/.test(response.url()));
    upload.release();
    const response = await saved;
    expect(response.ok()).toBe(true);
    await response.finished();
    await page.goBack();
    await expect(box(page)).toContainText("No file after all.");
    await expect.soft(group).toHaveCount(0);
    const posted = page.waitForRequest(sent => sent.method() === "POST" && /\/(comments|messages)$/.test(sent.url()));
    await page.getByTestId("task-chat-composer-send").last().click();
    const body = (await posted).postDataJSON();
    expect(body.body).not.toContain("/api/attachments/");
    expect(body.attachmentIds ?? []).toEqual([]);
  } finally {
    await f.restore();
  }
});

test("an upload that ends away from the page before the previous send settles survives that send", async ({ page, request }) => {
  const f = await setup(request);
  try {
    await page.goto(f.route);
    await box(page).click();
    await box(page).pressSequentially("First message.");
    const send = await holdPost(page, /\/(comments|messages)$/);
    await page.getByTestId("task-chat-composer-send").last().click();
    await send.started;
    const upload = await holdPost(page);
    await page.locator('input[type="file"]').last().setInputFiles({ name: "next.txt", mimeType: "text/plain", buffer: Buffer.from("next") });
    await upload.started;
    await page.getByRole("navigation", { name: "Workspace navigation" }).getByRole("link", { name: /^Inbox/ }).click();
    await expect(box(page)).toHaveCount(0);
    const submission = await page.evaluate(() => Object.keys(sessionStorage).find(key => key.endsWith(":submission:v1")));
    expect(submission).toBeTruthy();
    await page.evaluate(() => window.addEventListener("paperclip:draft-upload-finished", () => {
      document.body.dataset.uploadFinished = "yes";
    }, { once: true }));
    upload.release();
    await page.waitForFunction(() => document.body.dataset.uploadFinished === "yes");
    const sent = page.waitForResponse(response => response.request().method() === "POST" && /\/(comments|messages)$/.test(response.url()));
    send.release();
    expect((await sent).ok()).toBe(true);
    await page.waitForFunction(key => sessionStorage.getItem(key) === null, submission!);
    await page.goBack();
    await expect(files(page).getByText("next.txt")).toHaveCount(1);
  } finally {
    await f.restore();
  }
});

for (const phone of [false, true]) test.describe(phone ? "phone" : "computer", () => {
  test.use(phone ? { viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true } : { viewport: { width: 1280, height: 800 } });

  test("a file whose upload ends late doesn't take the twenty files of a full draft away", async ({ page, request }) => {
    const f = await setup(request);
    try {
      await page.goto(f.route);
      await box(page).click();
      await box(page).pressSequentially("Please read all of these.");
      const input = page.locator('input[type="file"]').last();
      const text = (name: string) => ({ name, mimeType: "text/plain", buffer: Buffer.from(`made-up ${name}`) });
      const names = Array.from({ length: 20 }, (_, i) => `offer-${String(i + 1).padStart(2, "0")}.txt`);
      await input.setInputFiles(names.map(text));
      const all = async () => { for (const name of names) await expect(files(page).getByText(name)).toHaveCount(1, { timeout: 30_000 }); };
      await all();
      await expect.poll(() => page.evaluate(() => Object.entries({ ...sessionStorage, ...localStorage })
        .some(([key, value]) => key.includes("attachments") && value.includes("offer-20.txt"))), { message: "the draft is saved with its files" }).toBe(true);
      const upload = await holdPost(page);
      await input.setInputFiles(text("one-more.txt"));
      await upload.started;
      // A way inside the app, so that the upload goes on.
      await page.getByRole("link", { name: /^Inbox/ }).filter({ visible: true }).first().click();
      await expect(box(page)).toHaveCount(0);
      const saved = page.waitForResponse(response => response.request().method() === "POST" && /\/attachments$/.test(response.url()));
      upload.release();
      const response = await saved;
      expect(response.ok()).toBe(true);
      await response.finished();
      await page.goBack();
      await expect(box(page)).toContainText("Please read all of these.");
      await all();
      await page.reload();
      await all();
      const posted = page.waitForRequest(sent => sent.method() === "POST" && /\/(comments|messages)$/.test(sent.url()));
      await page.getByTestId("task-chat-composer-send").last().click();
      expect((await posted).postDataJSON().attachmentIds).toHaveLength(20);
    } finally {
      await f.restore();
    }
  });
});
