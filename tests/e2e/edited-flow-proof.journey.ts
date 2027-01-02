import { expect, test } from "@playwright/test";

test("a person opens the app and finds a page that nobody has built", async ({ page }) => {
  await page.goto("/");
  await expect(page.getByRole("heading", { name: "A page that nobody has built", exact: true })).toBeVisible();
});
