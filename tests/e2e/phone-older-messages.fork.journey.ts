import { randomUUID } from "node:crypto";
import { expect, test, type Page } from "@playwright/test";
import { json, setup } from "./agent-chat.shared";

test.use({ viewport: { width: 390, height: 844 }, isMobile: true, hasTouch: true });

// A finger that pulls the page down, in steps, as a person's does.
async function swipeDown(page: Page) {
  const cdp = await page.context().newCDPSession(page);
  const touch = (type: string, y?: number) => cdp.send("Input.dispatchTouchEvent", { type: type as "touchStart", touchPoints: y === undefined ? [] : [{ x: 195, y }] });
  await touch("touchStart", 250);
  for (let y = 270; y <= 700; y += 43) await touch("touchMove", y);
  await touch("touchEnd");
  await cdp.detach();
}

test("on a phone, the older messages of a long chat come when I swipe up to them", async ({ page, request }) => {
  const chat = await setup(request);
  try {
    const conversation = await json(await request.post(chat.chatPath));
    await json(await request.post(`/api/issues/${conversation.id}/comments`, { data: { body: JSON.stringify({ action: "history" }), clientRequestId: randomUUID() } }));
    await expect.poll(async () => (await json(await request.get(`/api/issues/${conversation.id}/comments?limit=100`))).length, { timeout: 60_000 }).toBeGreaterThanOrEqual(66);
    await page.route("**/api/workspace-preferences/me", (route) => route.fulfill({ json: { userId: "local-board", coordinatorWorkspaceEnabled: true, updatedAt: null } }));
    await page.goto(chat.route);
    await expect(page.getByText("History message 64", { exact: true })).toBeInViewport({ timeout: 30_000 });
    await expect(page.getByText("History message 05", { exact: true })).toHaveCount(0);
    await expect(async () => {
      await swipeDown(page);
      await expect(page.getByText("History message 05", { exact: true })).toHaveCount(1, { timeout: 1_000 });
    }).toPass({ timeout: 30_000 });
  } finally { await chat.restore(); }
});
