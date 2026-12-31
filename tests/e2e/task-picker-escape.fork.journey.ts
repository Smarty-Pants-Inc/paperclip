import { expect, test } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

test("Escape closes a freshly filled task picker even when a resize frame is already queued", async ({ page, request }) => {
  test.setTimeout(90_000);
  const fixture = await setup(request);
  try {
    const stamp = Date.now();
    const targetTitle = `Escape target ${stamp}`;
    await json(await request.post(`/api/companies/${fixture.company.id}/issues`, {
      data: { title: targetTitle, status: "backlog" },
    }));
    const host = await json(await request.post(`/api/companies/${fixture.company.id}/issues`, {
      data: { title: `Escape host ${stamp}`, status: "backlog" },
    }));

    await page.goto(`/${fixture.company.issuePrefix}/issues/${host.identifier}`);
    const editor = page.getByTestId("task-chat-composer-input").locator('[contenteditable="true"]');
    await expect(editor).toBeVisible({ timeout: 30_000 });
    await editor.click();
    await page.keyboard.type("@");
    const menu = page.getByTestId("mention-autocomplete-menu");
    await expect(menu.getByRole("button", { name: new RegExp(targetTitle) })).toBeVisible({ timeout: 15_000 });

    await page.evaluate(() => {
      const editable = document.activeElement;
      if (!(editable instanceof HTMLElement) || !editable.closest('[contenteditable="true"]')) {
        throw new Error("Expected the composer editable to be focused before closing the task picker");
      }
      window.dispatchEvent(new Event("resize"));
      editable.dispatchEvent(new KeyboardEvent("keydown", {
        key: "Escape",
        code: "Escape",
        bubbles: true,
        cancelable: true,
      }));
    });

    await expect(menu).toBeHidden({ timeout: 1_000 });
    await expect.poll(async () => page.evaluate(() => new Promise<boolean>((resolve) => {
      requestAnimationFrame(() => requestAnimationFrame(() => {
        const current = document.querySelector('[data-testid="mention-autocomplete-menu"]');
        if (!(current instanceof HTMLElement)) {
          resolve(true);
          return;
        }
        const style = getComputedStyle(current);
        resolve(style.display === "none" || style.visibility === "hidden" || current.getClientRects().length === 0);
      }));
    })), { timeout: 5_000, intervals: [100, 250, 500] }).toBe(true);
  } finally {
    await fixture.restore();
  }
});
