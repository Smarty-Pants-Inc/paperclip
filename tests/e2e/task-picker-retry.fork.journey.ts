import { expect, test } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

test("reopening the task picker after a failed task index read retries once and a healthy reopen sends nothing", async ({ page, request }, testInfo) => {
  test.setTimeout(150_000);
  const fixture = await setup(request);
  const indexGets: string[] = [];
  const counts = {
    failedGets: 0,
    beforeReopen: 0,
    afterReopen: 0,
    reopenGets: null as number | null,
    healthyReopenGets: null as number | null,
  };
  try {
    const stamp = Date.now();
    const targetTitle = `Retry target ${stamp}`;
    await json(await request.post(`/api/companies/${fixture.company.id}/issues`, {
      data: { title: targetTitle, status: "backlog" },
    }));
    const hostTitle = `Retry host ${stamp}`;
    const host = await json(await request.post(`/api/companies/${fixture.company.id}/issues`, {
      data: { title: hostTitle, status: "backlog" },
    }));

    let failIndex = true;
    await page.route(`**/api/companies/${fixture.company.id}/issues?**`, async (route) => {
      const url = new URL(route.request().url());
      const isMentionIndex = url.searchParams.get("view") === "index"
        && url.searchParams.get("limit") === "100"
        && url.searchParams.get("sortField") === "updated"
        && url.searchParams.get("sortDir") === "desc";
      if (isMentionIndex) {
        indexGets.push(url.search);
        if (failIndex) return route.abort("failed");
      }
      return route.continue();
    });

    await page.goto(`/${fixture.company.issuePrefix}/issues/${host.identifier}`);
    const editor = page.getByTestId("task-chat-composer-input").locator('[contenteditable="true"]');
    await expect(editor).toBeVisible({ timeout: 30_000 });
    await expect.poll(() => indexGets.length, { timeout: 20_000 }).toBeGreaterThan(0);

    await editor.click();
    await page.keyboard.type("@");
    const menu = page.getByTestId("mention-autocomplete-menu");
    await expect(menu.getByRole("status")).toHaveText("Could not load tasks. Close and reopen to retry.", { timeout: 60_000 });
    counts.failedGets = indexGets.length;

    await page.keyboard.press("Escape");
    await expect(menu).toBeHidden();
    failIndex = false;
    counts.beforeReopen = indexGets.length;
    await page.keyboard.press("Backspace");
    await page.keyboard.type("@");

    await expect.poll(() => {
      counts.reopenGets = indexGets.length - counts.beforeReopen;
      return counts.reopenGets;
    }, { timeout: 10_000, intervals: [100, 250, 500] }).toBe(1);
    counts.afterReopen = indexGets.length;
    await expect(menu.getByRole("button", { name: new RegExp(targetTitle) })).toBeVisible({ timeout: 15_000 });

    await page.keyboard.press("Escape");
    await expect(menu).toBeHidden();
    const beforeHealthyReopen = indexGets.length;
    await page.keyboard.press("Backspace");
    await page.keyboard.type("@");
    await expect(menu.getByRole("button", { name: new RegExp(targetTitle) })).toBeVisible({ timeout: 15_000 });
    await page.evaluate(() => new Promise<void>((resolve) => requestAnimationFrame(() => requestAnimationFrame(() => resolve()))));
    counts.healthyReopenGets = indexGets.length - beforeHealthyReopen;
    expect(counts.healthyReopenGets).toBe(0);
    expect(counts.reopenGets).toBe(1);
  } finally {
    const summary = { ...counts, requests: indexGets };
    console.log(`task-picker-retry counts: ${JSON.stringify(summary)}`);
    await testInfo.attach("task-picker-retry-counts", {
      body: JSON.stringify(summary, null, 2),
      contentType: "application/json",
    });
    await fixture.restore();
  }
});
