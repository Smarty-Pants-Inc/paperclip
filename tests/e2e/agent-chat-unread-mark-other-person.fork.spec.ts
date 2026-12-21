import { test, expect } from "@playwright/test";
import { digestFrom, makeOtherPersonsMainAgent, setup, unreadMarks } from "./agent-chat-unread-mark.fork.shared";

test.setTimeout(150_000);

// A digest is delivered to the person responsible for the agent, also when that agent is another person's main agent:
// the chat has no row of its own for the viewer then (the row under the colleague opens the colleague's chat), so the
// unread count is shown once as a link to the viewer's chat list.
test("an unread digest from another person's main agent is shown once, as a link to the chat list", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 2 });
  const theirs = f.agents[1];
  try {
    await makeOtherPersonsMainAgent(f.company.id, theirs.id);
    await page.goto(`/${f.company.issuePrefix}/issues`);
    const nav = page.getByRole("navigation", { name: "Workspace navigation" });
    await expect(nav.getByText(theirs.name)).toBeVisible({ timeout: 30_000 });
    await digestFrom(request, f, theirs.id);
    const link = nav.getByRole("link", { name: "1 unread chats" });
    await expect(link).toHaveCount(1, { timeout: 45_000 });
    await expect(link).toHaveAttribute("href", new RegExp(`/${f.company.issuePrefix}/chats$`));
    await expect(unreadMarks(page)).toHaveCount(0); // no row is marked: none of them opens the viewer's chat
    await link.click();
    await page.getByRole("link", { name: new RegExp(theirs.name) }).first().click();
    await expect(page).toHaveURL(/\/chats\/.+/);
    await expect(nav.getByRole("link", { name: /unread chats/ })).toHaveCount(0, { timeout: 20_000 });
  } finally { await f.restore(); }
});

// Every agent shown in the agents section stays out of the pins, so a pin of another person's main agent is not drawn:
// the unread chat with it is counted in the link, and no row is marked.
test("an unread chat with another person's main agent that the viewer pinned is shown once, as the link", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 2 });
  const theirs = f.agents[1];
  try {
    await makeOtherPersonsMainAgent(f.company.id, theirs.id);
    await page.addInitScript(([key, value]) => localStorage.setItem(key, value), [
      `paperclip.coordinator.pinned-nav.v1:${encodeURIComponent("local-board")}`, JSON.stringify([`agent-chat:${f.company.id}:${theirs.id}`]),
    ]);
    await page.goto(`/${f.company.issuePrefix}/issues`);
    const nav = page.getByRole("navigation", { name: "Workspace navigation" });
    await expect(nav.getByText(theirs.name).first()).toBeVisible({ timeout: 30_000 });
    await digestFrom(request, f, theirs.id);
    await expect(nav.getByRole("link", { name: "1 unread chats" })).toHaveCount(1, { timeout: 45_000 });
    expect(theirs.urlKey).toBeTruthy();
    const chatPath = `/${f.company.issuePrefix}/chats/${encodeURIComponent(theirs.urlKey)}`;
    await expect(nav.locator(`.design-sidebar-pinned-row a[href="${chatPath}"]`)).toHaveCount(0);
    await expect(unreadMarks(page)).toHaveCount(0);
  } finally { await f.restore(); }
});
