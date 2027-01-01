import { expect, test } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

// The task page pins its header over the top of the thread. A reader who scrolled up must stay put when a message that
// is wholly under that header changes: here the same person removes it from another window.
for (const [screen, use] of [
  ["a phone", { viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true }],
  ["a computer", { viewport: { width: 1280, height: 900 } }],
] as const) {
  test.describe(`on ${screen}`, () => {
    test.use(use);

    test("what I am reading stays put when a message hidden under the pinned header changes", async ({ page, request }) => {
      const chat = await setup(request);
      try {
        const task = await json(await request.post(`/api/companies/${chat.company.id}/issues`, { data: { title: "Paint the long fence" } }));
        const ids: string[] = [];
        for (const name of ["FIRST", "SECOND", "THIRD"]) {
          const body = Array.from({ length: 14 }, (_, line) => `${name} line ${line + 1}: notes about the fence.`).join("\n\n");
          ids.push((await json(await request.post(`/api/issues/${task.id}/comments`, { data: { body } }))).id);
        }
        await page.goto(`/${chat.company.issuePrefix}/issues/${task.identifier}`);
        const scroller = page.getByTestId("task-chat-scroller");
        const row = (name: string) => scroller.locator("[data-thread-anchor]").filter({ hasText: `${name} line 1:` });
        await expect(page.getByText("THIRD line 14:", { exact: false })).toBeInViewport({ timeout: 30_000 });

        // I scroll up with the wheel, then rest with the second message just below the header.
        await scroller.hover();
        const belowHeader = () => row("SECOND").evaluate((element) => {
          const header = document.querySelector("[data-pinned-thread-header]")!;
          return Math.round(element.getBoundingClientRect().top - header.getBoundingClientRect().bottom);
        });
        await expect(async () => {
          await page.mouse.wheel(0, -300);
          await expect(scroller.getByRole("button", { name: "Scroll to latest" }).or(page.getByRole("button", { name: "Scroll to latest" }))).toBeVisible({ timeout: 1_000 });
        }).toPass({ timeout: 30_000 });
        await expect(async () => {
          const off = await belowHeader() - 10;
          await scroller.evaluate((element, by) => { element.scrollTop += by; }, off);
          expect(Math.abs(await belowHeader() - 10)).toBeLessThanOrEqual(1);
        }).toPass({ timeout: 30_000 });
        const top = () => row("SECOND").evaluate((element) => Math.round(element.getBoundingClientRect().top));
        const before = await top();

        await json(await request.delete(`/api/issues/${task.id}/comments/${ids[0]}`));
        await expect(row("FIRST")).toHaveCount(0, { timeout: 30_000 });
        await expect.poll(async () => Math.abs(await top() - before)).toBeLessThanOrEqual(1);
      } finally { await chat.restore(); }
    });
  });
}
