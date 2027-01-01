import { expect, test } from "@playwright/test";
import { instrumentNavLog } from "./helpers/onboarding-landing";
import { assertOnlyChatExists, installLaunchIntercepts, runOnboardingWizard } from "./conference-room-onboarding.shared";

test.describe("Chat launch after onboarding wizard", () => {
  for (const [title, existing] of [
    ["opens chat without creating a task or project", false],
    ["lands on chat even when a company already exists", true],
  ] as const) {
    test(title, async ({ page, baseURL }) => {
      await instrumentNavLog(page);
      await installLaunchIntercepts(page, baseURL);
      if (existing) {
        const seed = await page.request.post("/api/companies", { data: { name: `Existing ${Date.now()}` } });
        expect(seed.ok()).toBe(true);
      }

      const company = `Welcome ${Date.now()}`;
      await runOnboardingWizard(page, company);
      await expect(page).toHaveURL(/\/chats\/[^/]+$/);
      const landing = page.url();
      // The fork opens the conversation alone. Show the list before checking its only link.
      const show = page.getByRole("button", { name: "Show chat list", exact: true });
      await expect(show).toHaveAttribute("aria-pressed", "false");
      await expect(page.getByRole("navigation", { name: "Agent conversations" })).toHaveCount(0);
      await show.click();
      await assertOnlyChatExists(page, company);
      await expect(page).toHaveURL(landing);
      const paths = await page.evaluate(() => (window as unknown as { __navLog: string[] }).__navLog);
      expect(paths.filter(path => /\/dashboard(\/|$)/.test(path))).toEqual([]);
    });
  }
});
