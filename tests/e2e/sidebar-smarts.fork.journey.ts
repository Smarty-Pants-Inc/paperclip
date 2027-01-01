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

test("pinning the last workspace page moves focus to it; unpinning restores More closed", async ({ page, request }) => {
  const f = await setup(request);
  try {
    const prefs = `/api/companies/${f.company.id}/sidebar-preferences/me`;
    const seeded = await request.put(prefs, { data: {
      expectedUserId: "local-board", expectedPinnedNavigation: null,
      pinnedNavigation: [
        "new-task", "/issues", "/decisions", "/search", "/dashboard", "/projects", "/routines",
        "/artifacts", "/records", "/agents/all", "/skills", "/apps", "/activity",
      ],
    } });
    expect(seeded.ok()).toBe(true);
    await page.goto(`/${f.company.issuePrefix}/issues`);
    const nav = page.getByRole("navigation", { name: "Workspace navigation" });
    const more = nav.getByRole("button", { name: "More workspace pages" });
    const menu = page.locator('[aria-label="More workspace pages"][tabindex="-1"]');
    const saved = () => page.waitForResponse(r => r.url().endsWith(prefs) && r.request().method() === "PUT");
    await expect(nav.getByRole("button", { name: "Reorder pinned Audit" })).toBeVisible();
    await more.click();
    await expect(menu.getByRole("link")).toHaveCount(1);
    const pinned = saved();
    await menu.getByRole("button", { name: "Pin Settings", exact: true }).click();
    expect((await pinned).ok()).toBe(true);
    await expect(more).toHaveCount(0);
    const settings = nav.locator(`.design-sidebar-pinned-row a[href="/${f.company.issuePrefix}/settings"]`);
    await expect(settings).toBeFocused();
    await settings.hover();
    const unpinned = saved();
    await nav.getByRole("button", { name: "Unpin Settings", exact: true }).click();
    expect((await unpinned).ok()).toBe(true);
    await expect(more).toBeVisible();
    await expect(menu).toHaveCount(0);
    await more.click();
    await expect(menu.getByRole("link")).toHaveCount(1);
    await expect(menu.getByRole("link")).toHaveAttribute("href", `/${f.company.issuePrefix}/settings`);
    await expect(menu.getByRole("separator")).toHaveCount(0);
  } finally { await f.restore(); }
});
