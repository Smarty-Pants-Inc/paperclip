import { test, expect } from "@playwright/test";

test.setTimeout(150_000);

// The throwaway local_trusted server's local board is the instance admin, so it may change the setting. A new
// organization starts with it on; the board turns it off from the settings page, the change survives a reload and
// shows in the organization's own read, and the board turns it back on.
test("a new organization has 'Smarties talk across orgs' on, and the board turns it off and on from settings", async ({ page, request }) => {
  const created = await request.post("/api/companies", { data: { name: `Cross org ${Date.now()}` } });
  expect(created.ok()).toBe(true);
  const company = await created.json();

  const toggle = () => page.getByTestId("company-settings-smarties-cross-org-toggle");
  await page.goto(`/${company.issuePrefix}/company/settings`);
  await expect(page.getByTestId("company-settings-team-section")).toBeVisible({ timeout: 45_000 });
  await expect(toggle()).toBeVisible({ timeout: 20_000 });
  await expect(toggle()).toHaveAttribute("aria-checked", "true");
  await expect(toggle()).toBeEnabled();
  expect(company.primaryAgentsCrossCompanyEnabled).toBe(true);

  await toggle().click();
  await expect(toggle()).toHaveAttribute("aria-checked", "false", { timeout: 20_000 });
  await page.reload();
  await expect(toggle()).toHaveAttribute("aria-checked", "false", { timeout: 45_000 });
  const afterOff = await (await request.get(`/api/companies/${company.id}`)).json();
  expect(afterOff.primaryAgentsCrossCompanyEnabled).toBe(false);

  await toggle().click();
  await expect(toggle()).toHaveAttribute("aria-checked", "true", { timeout: 20_000 });
  const afterOn = await (await request.get(`/api/companies/${company.id}`)).json();
  expect(afterOn.primaryAgentsCrossCompanyEnabled).toBe(true);
});
