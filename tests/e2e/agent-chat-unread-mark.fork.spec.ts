import { test, expect } from "@playwright/test";
import { digestFrom, setup, unreadMarks } from "./agent-chat-unread-mark.fork.shared";

test.setTimeout(150_000);

// With no Chat entry in the sidebar, an unread chat is marked on its agent's row. The mark is exactly one element.
test("an unread digest from the person's own main agent marks its row in the agents section", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 2 });
  try {
    await page.goto(`/${f.company.issuePrefix}/issues`);
    const workspace = page.getByRole("navigation", { name: "Workspace navigation" });
    await expect(workspace).toBeVisible();
    await expect(workspace.getByRole("link", { name: "Chat", exact: true })).toHaveCount(0);
    await digestFrom(request, f, f.agent.id);
    await expect(unreadMarks(page)).toHaveCount(1, { timeout: 45_000 });
    const nav = page.getByRole("navigation", { name: "Workspace navigation" });
    await expect(nav.getByRole("link", { name: new RegExp(`^${f.agent.name}`) }).getByLabel(/unread chats/)).toHaveCount(1);
    await nav.getByRole("link", { name: new RegExp(`^${f.agent.name}`) }).click();
    await expect(unreadMarks(page)).toHaveCount(0, { timeout: 20_000 });
  } finally { await f.restore(); }
});

test("a first digest from a never-visited agent that is nobody's main agent is marked once, in recents", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 2 });
  const other = f.agents[1];
  try {
    await page.goto(`/${f.company.issuePrefix}/issues`);
    await expect(page.getByRole("navigation", { name: "Workspace navigation" })).toBeVisible();
    await digestFrom(request, f, other.id);
    await expect(unreadMarks(page)).toHaveCount(1, { timeout: 45_000 });
    const recents = page.getByRole("region", { name: "Recents" });
    await expect(recents.getByRole("link", { name: new RegExp(`^${other.name}`) }).getByLabel(/unread chats/)).toHaveCount(1);
    await recents.getByRole("link", { name: new RegExp(`^${other.name}`) }).click();
    await expect(unreadMarks(page)).toHaveCount(0, { timeout: 20_000 });
  } finally { await f.restore(); }
});

test("an unread chat of a pinned agent is marked once, on its pin", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 2 });
  const other = f.agents[1];
  try {
    const userId = "local-board"; // the local-trusted board user
    await page.addInitScript(([key, value]) => localStorage.setItem(key, value), [
      `paperclip.coordinator.pinned-nav.v1:${encodeURIComponent(userId)}`, JSON.stringify([`agent-chat:${f.company.id}:${other.id}`]),
    ]);
    await page.goto(`/${f.company.issuePrefix}/issues`);
    await expect(page.getByRole("navigation", { name: "Workspace navigation" })).toBeVisible();
    await digestFrom(request, f, other.id);
    await expect(unreadMarks(page)).toHaveCount(1, { timeout: 45_000 });
    await expect(page.locator(".design-sidebar-pinned-row").getByRole("button", { name: `Unpin ${other.name}` })).toBeVisible();
    await expect(page.locator(".design-sidebar-pinned-row").getByLabel(/unread chats/)).toHaveCount(1);
  } finally { await f.restore(); }
});
