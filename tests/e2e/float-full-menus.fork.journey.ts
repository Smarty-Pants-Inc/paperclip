import { expect, test } from "./float.shared";

test("Float hides Legacy UI even with full menus", async ({ float }) => {
  const page = await float.admin.open("/company/settings/instance/experimental");
  await expect(page.getByRole("heading", { name: "Experimental", exact: true })).toBeVisible({ timeout: 45_000 });
  // Positive control: the sibling in the same personalSettings fragment disappears under short menus.
  await expect(page.getByRole("switch", { name: /classic workspace/i })).toBeVisible({ timeout: 45_000 });
  await expect(page.locator("html")).toHaveAttribute("data-ui-float", "");
  await expect(page.getByText("Legacy UI", { exact: true })).toHaveCount(0);
});
