import { expect, test, type Page } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

test.setTimeout(180_000);

const CARDS = 24;
const card = "[data-attention-card]";

/** Opens the Inbox from the chat with one click. Returns how many cards the first frame that shows a card holds. */
async function openInbox(page: Page) {
  await page.evaluate((selector) => {
    (window as any).__firstCards = undefined;
    const watch = () => {
      const count = document.querySelectorAll(selector).length;
      if (count) (window as any).__firstCards = count;
      else requestAnimationFrame(watch);
    };
    requestAnimationFrame(watch);
  }, card);
  await page.getByRole("link", { name: /^Inbox/ }).first().click();
  await expect(page.locator(card).first()).toBeVisible({ timeout: 30_000 });
  return page.evaluate(() => (window as any).__firstCards as number);
}

// A long Inbox shows its first cards without building every card first, and still reaches the last one.
test("a long Inbox opens with its first cards and draws the rest as the person scrolls", async ({ page, request }) => {
  const f = await setup(request);
  try {
    for (let n = 0; n < CARDS; n++) {
      const issue = await json(await request.post(`/api/companies/${f.company.id}/issues`, { data: { title: `Inbox task ${n}`, status: "todo" } }));
      await json(await request.post(`/api/issues/${issue.id}/interactions`, { data: {
        kind: "request_confirmation", title: `Request ${n}`, continuationPolicy: "none",
        payload: { version: 1, prompt: `Publish report ${n}? ${"The report is ready to read. ".repeat(12)}`, acceptLabel: "Approve", rejectLabel: "Decline" },
      } }));
    }
    await page.goto(f.route);
    await expect(page.getByRole("link", { name: /^Inbox/ }).first()).toBeVisible({ timeout: 30_000 });
    expect(await openInbox(page), "cards in the first frame").toBeLessThan(CARDS);
    await expect(page.getByText(`${CARDS} decisions`)).toBeVisible();

    // Scrolling reaches every card.
    await expect(async () => {
      await page.locator(card).last().scrollIntoViewIfNeeded();
      expect(await page.locator(card).count()).toBe(CARDS);
    }).toPass({ timeout: 30_000 });

    // Back from a task returns to the same card, with the cards above it in place.
    const last = page.locator(card).last();
    await last.scrollIntoViewIfNeeded();
    const id = await last.getAttribute("data-attention-card");
    await last.locator('a[href*="/issues/"]').first().click();
    await expect(page).toHaveURL(/\/issues\//);
    await page.goBack();
    await expect(page).toHaveURL(/\/decisions$/);
    await expect(page.locator(`[data-attention-card="${id}"]`)).toBeInViewport({ timeout: 30_000 });

    // A second visit, opened from that task, starts with its own first cards. Back past it still returns to the same card of the first visit.
    await page.locator(`[data-attention-card="${id}"]`).locator('a[href*="/issues/"]').first().click();
    await expect(page).toHaveURL(/\/issues\//);
    expect(await openInbox(page), "cards in the first frame").toBeLessThan(CARDS);
    await page.goBack();
    await expect(page).toHaveURL(/\/issues\//);
    await expect(page.locator(card)).toHaveCount(0);
    await page.goBack();
    await expect(page).toHaveURL(/\/decisions$/);
    await expect(page.locator(`[data-attention-card="${id}"]`)).toBeInViewport({ timeout: 30_000 });

    // The previous-card key, pressed first, goes to the last card of the page, and the next-card key goes on to the first.
    await page.goto(f.route);
    await expect(page.getByRole("link", { name: /^Inbox/ }).first()).toBeVisible({ timeout: 30_000 });
    expect(await openInbox(page), "cards in the first frame").toBeLessThan(CARDS);
    await page.keyboard.press("k");
    await expect(page.locator(card).nth(CARDS - 1)).toHaveAttribute("data-keyboard-selected", "true");
    await page.keyboard.press("j");
    await expect(page.locator(card).first()).toHaveAttribute("data-keyboard-selected", "true");

    // The next-card key passes the first cards and does not wrap at them.
    await page.goto(f.route);
    await expect(page.getByRole("link", { name: /^Inbox/ }).first()).toBeVisible({ timeout: 30_000 });
    await openInbox(page);
    for (let n = 0; n < 10; n++) {
      await page.keyboard.press("j");
      await expect(page.locator(card).nth(n)).toHaveAttribute("data-keyboard-selected", "true");
    }
  } finally {
    await f.restore();
  }
});
