import { expect, test } from "@playwright/test";

test("the rendered report explicitly blocks connections without relying on default-src", async ({ page }) => {
  await page.goto("/iframe.html?id=html-artifacts-01-preview--interactive-report&viewMode=story");
  const report = page.frameLocator('iframe[title="repository-usage.html rendered HTML"]');
  const policy = report.locator('meta[http-equiv="Content-Security-Policy"]').first();
  await expect(policy).toHaveAttribute("content", /(?:^|;)\s*connect-src\s+'none'\s*(?:;|$)/);
});
