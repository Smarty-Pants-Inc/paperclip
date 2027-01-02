import { expect, test } from "@playwright/test";

// Proof only, never for landing: a new test that is red on purpose, in a flow that the line lists as "report".
test("a person opens the app and finds a page that nobody has built", async ({ page }) => {
  await page.goto("/");
  await expect(page.getByRole("heading", { name: "A page that nobody has built", exact: true })).toBeVisible();
});
