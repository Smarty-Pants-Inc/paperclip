import { expect, test, type Page } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

test.setTimeout(150_000);

const box = (page: Page) => page.getByTestId("task-chat-composer-input").last().locator('[contenteditable="true"],textarea').first();
const files = (page: Page) => page.getByTestId("task-chat-composer-attachments");

/** Holds every upload on the server's side of the page until it is let go. */
async function holdUploads(page: Page) {
  let release!: () => void;
  const held = new Promise<void>(resolve => { release = resolve; });
  let arrived!: () => void;
  const started = new Promise<void>(resolve => { arrived = resolve; });
  await page.route(/\/attachments$/, async route => {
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
      const upload = await holdUploads(page);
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

test("a file the person took back before it was uploaded does not come back with the draft", async ({ page, request }) => {
  const f = await setup(request);
  try {
    await page.goto(f.route);
    await box(page).click();
    await box(page).pressSequentially("No file after all.");
    const upload = await holdUploads(page);
    await page.locator('input[type="file"]').last().setInputFiles({ name: "wrong.txt", mimeType: "text/plain", buffer: Buffer.from("made-up") });
    await upload.started;
    await files(page).getByRole("button", { name: /remove/i }).click();
    await expect(page.getByText("wrong.txt")).toHaveCount(0);
    await page.getByRole("navigation", { name: "Workspace navigation" }).getByRole("link", { name: /^Inbox/ }).click();
    await expect(box(page)).toHaveCount(0);
    const saved = page.waitForResponse(response => response.request().method() === "POST" && /\/attachments$/.test(response.url()));
    upload.release();
    await saved;
    await page.waitForTimeout(500);
    await page.goBack();
    await expect(box(page)).toContainText("No file after all.");
    await expect(page.getByText("wrong.txt")).toHaveCount(0);
  } finally {
    await f.restore();
  }
});
