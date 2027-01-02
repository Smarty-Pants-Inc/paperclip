import { test, expect } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

// Whoever runs the server finds the switch "Smarts" among the experimental settings. It is off at first, stays as it was
// turned after a reload, and can be reached and turned on a phone too.
const SCREENS = { computer: { width: 1280, height: 800 }, phone: { width: 390, height: 844 } };

for (const [screen, viewport] of Object.entries(SCREENS)) {
  test(`the switch for Smarts is off at first and stays as it was turned, on a ${screen}`, async ({ page, request }, testInfo) => {
    const f = await setup(request);
    const saved = async () => (await json(await request.get("/api/instance/settings/experimental"))).enableSmarts;
    try {
      await page.setViewportSize(viewport);
      expect(await saved(), "off at first").toBe(false);
      await page.goto(`/${f.company.issuePrefix}/company/settings/instance/experimental`);
      const smarts = page.getByRole("switch", { name: "Toggle Smarts experimental setting" });
      await expect(smarts).toHaveAttribute("aria-checked", "false", { timeout: 45_000 });
      for (const on of [true, false]) {
        await smarts.click();
        await expect(smarts).toHaveAttribute("aria-checked", String(on));
        await expect.poll(saved).toBe(on);
        await page.reload();
        await expect(smarts, "the same after a reload").toHaveAttribute("aria-checked", String(on), { timeout: 45_000 });
        if (on) await smarts.scrollIntoViewIfNeeded().then(() => page.screenshot({ path: testInfo.outputPath(`smarts-on-${screen}.png`) }));
      }
    } finally {
      await request.patch("/api/instance/settings/experimental", { data: { enableSmarts: false } });
      await f.restore();
    }
  });
}
