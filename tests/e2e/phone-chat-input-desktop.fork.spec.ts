import { test, expect } from "@playwright/test";
import { setup, json } from "./agent-chat.shared";
import {
  themes, openChat, card, editor, add, selector, sendButton, rect, capture,
} from "./phone-chat-input.shared";

// Split from phone-chat-input.spec.ts: desktop cases unchanged.
for (const theme of themes) test.describe(`desktop ${theme}`, () => {
  test.use({ viewport: { width: 1280, height: 900 }, isMobile: false, hasTouch: false, deviceScaleFactor: 1, colorScheme: theme });
  test("contracts: existing actions row stays below field", async ({ page, request }, info) => {
    const fixture = await setup(request);
    try {
      await openChat(page, request, theme, fixture);
      await capture(page, info, "desktop");
      expect(await card(page).getAttribute("data-composer-layout")).not.toBe("phone-row");
      const input = await rect(editor(page));
      const actions = await rect(page.getByTestId("task-chat-composer-actions").last());
      expect(actions.y).toBeGreaterThanOrEqual(input.bottom);
      const buttons = await Promise.all([add(page), selector(page), sendButton(page)].map(rect));
      const centers = buttons.map(r => r.y + r.height / 2);
      expect(Math.max(...centers) - Math.min(...centers)).toBeLessThanOrEqual(4);
      await selector(page).click();
      const slider = page.locator("#composer-run-effort");
      await expect(slider).toBeVisible();
      const track = await rect(slider);
      expect(track.height).toBeGreaterThanOrEqual(52);
      await page.mouse.click(track.right - 2, track.y + track.height / 2);
      const max = Number(await slider.getAttribute("max"));
      expect(await slider.inputValue()).toBe(String(max));
      expect(await slider.getAttribute("aria-valuetext")).toBe("Extra High");
      await capture(page, info, "desktop-slider-highest");
      await slider.focus();
      await slider.press("Home");
      expect(await slider.getAttribute("aria-valuetext")).toBe("Default");
      await slider.press("ArrowRight");
      expect(await slider.inputValue()).toBe("1");
      await slider.press("ArrowLeft");
      expect(await slider.inputValue()).toBe("0");
      await slider.press("End");
      expect(await slider.inputValue()).toBe(String(max));
      const usable = track.width - 28;
      const y = track.y + track.height / 2;
      await page.mouse.move(track.right - 14, y);
      await page.mouse.down();
      await page.mouse.move(track.x + 14 + usable * (2.4 / max), y, { steps: 12 });
      await page.mouse.up();
      expect(await slider.inputValue()).toBe("2");
      expect(await slider.getAttribute("aria-valuetext")).toBe("Minimal");
      await capture(page, info, "desktop-slider-drag-snapped");
      await slider.press("Escape");
      await expect(slider).toBeHidden();
    } finally {
      await page.goto("about:blank");
      await page.unrouteAll({ behavior: "wait" });
      await fixture.restore();
      await json(await request.patch(`/api/companies/${fixture.company.id}`, { data: { status: "archived" } }));
    }
  });
});
