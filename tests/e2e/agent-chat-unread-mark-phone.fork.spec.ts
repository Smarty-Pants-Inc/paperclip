import { test, expect } from "@playwright/test";
import { digestFrom, json, setup } from "./agent-chat-unread-mark.fork.shared";

test.setTimeout(150_000);

test("on a phone the unread count rides on the button that opens the sidebar and clears when the chat is opened", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 2 });
  try {
    await page.setViewportSize({ width: 390, height: 844 });
    await page.goto(`/${f.company.issuePrefix}/issues`);
    const open = page.getByRole("button", { name: /^Open sidebar/ });
    await expect(open).toBeVisible({ timeout: 30_000 });
    const tabs = page.getByRole("navigation", { name: "Mobile navigation" });
    await expect(tabs.getByRole("link", { name: "Tasks" })).toBeVisible();
    await expect(tabs.getByRole("link", { name: /^Chat/ })).toHaveCount(0);
    await digestFrom(request, f, f.agents[1].id);
    await expect(page.getByRole("button", { name: "Open sidebar, 1 unread chats" })).toBeVisible({ timeout: 45_000 });
    await page.getByRole("button", { name: "Open sidebar, 1 unread chats" }).click();
    await page.getByRole("region", { name: "Recents" }).getByRole("link", { name: new RegExp(`^${f.agents[1].name}`) }).click();
    await expect(page.getByRole("button", { name: "Open sidebar", exact: true })).toBeVisible({ timeout: 20_000 });
  } finally { await f.restore(); }
});

test("on a phone a task opened from Mine still shows the unread count on the button that opens the sidebar", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 2 });
  try {
    const task = await json(await request.post(`/api/companies/${f.company.id}/issues`, { data: { title: "A personal task", status: "todo" } }));
    await page.setViewportSize({ width: 390, height: 844 });
    await page.goto(`/${f.company.issuePrefix}/issues?view=mine`);
    await expect(page.getByRole("button", { name: /^Open sidebar/ })).toBeVisible({ timeout: 30_000 });
    await digestFrom(request, f, f.agents[1].id);
    await expect(page.getByRole("button", { name: "Open sidebar, 1 unread chats" })).toHaveCount(1, { timeout: 45_000 });
    await page.locator(`[data-issue-id="${task.id}"]`).getByRole("link").first().click();
    await expect(page.getByRole("button", { name: "Back to inbox" })).toBeVisible({ timeout: 20_000 });
    await expect(page.getByRole("button", { name: "Open sidebar, 1 unread chats" })).toHaveCount(1);
  } finally { await f.restore(); }
});
