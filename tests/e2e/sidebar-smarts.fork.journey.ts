import { expect, test } from "@playwright/test";
import { setup } from "./agent-chat.shared";

test("the Smarts sidebar heading collapses and reopens the workspace links", async ({ page, request }) => {
  const f = await setup(request);
  try {
    await page.goto(`/${f.company.issuePrefix}/issues`);
    const nav = page.getByRole("navigation", { name: "Workspace navigation" });
    const tasks = nav.getByRole("link", { name: "Tasks", exact: true });
    await expect(tasks).toBeVisible();
    await expect(nav.getByText("Smarts", { exact: true })).toBeVisible();
    await nav.getByRole("button", { name: "Collapse Smarts" }).click();
    await expect(tasks).toBeHidden();
    await nav.getByRole("button", { name: "Expand Smarts" }).click();
    await expect(tasks).toBeVisible();
  } finally { await f.restore(); }
});
