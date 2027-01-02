import { expect, test } from "./float.shared";

test("Float hides Legacy UI even with full menus", async ({ float }) => {
  const page = await float.admin.open("/company/settings/instance/experimental");
  await expect(page.getByRole("heading", { name: "Experimental", exact: true })).toBeVisible({ timeout: 45_000 });
  // Positive control: the sibling in the same personalSettings fragment disappears under short menus.
  await expect(page.getByRole("switch", { name: /classic workspace/i })).toBeVisible({ timeout: 45_000 });
  await expect(page.locator("html")).toHaveAttribute("data-ui-float", "");
  await expect(page.getByText("Legacy UI", { exact: true })).toHaveCount(0);
});

test("The older frame marks the same pages for the look, and no task", async ({ float }, testInfo) => {
  const { admin, company } = float;
  const task = await admin.ok<{ identifier: string }>("POST", `/api/companies/${company.id}/issues`, { title: "Order new cards", status: "todo" });
  const page = await admin.open("/company/settings/instance/experimental");
  const turn = async (name: RegExp, on: "true" | "false") => {
    const control = page.getByRole("switch", { name });
    await expect(control).toBeEnabled({ timeout: 45_000 });
    if (await control.getAttribute("aria-checked") !== on) await control.click();
    await expect(control).toHaveAttribute("aria-checked", on, { timeout: 45_000 });
    await expect(control).toBeEnabled({ timeout: 45_000 });
  };
  await turn(/classic workspace/i, "true");
  await turn(/Streamlined UI/, "false");
  const main = page.locator("#main-content");
  for (const [path, marked] of [["/goals", true], ["/dashboard", true], [`/issues/${task.identifier}`, false], ["/projects", true]] as const) {
    await page.goto(float.url(path));
    await expect(main).toBeVisible({ timeout: 45_000 });
    // It is the older frame: the page has loaded its file.
    expect(await page.evaluate(() => performance.getEntriesByType("resource").some(({ name }) => /Layout\.production/.test(name))), path).toBe(true);
    await expect(page.locator("html")).toHaveAttribute("data-ui-float", "");
    if (marked) await expect(main, path).toHaveClass(/\bfloat-shared\b/);
    else await expect(main, path).not.toHaveClass(/\bfloat-shared\b/);
    await page.screenshot({ path: testInfo.outputPath(`older-frame${path.replaceAll("/", "-")}.png`) });
  }
});
