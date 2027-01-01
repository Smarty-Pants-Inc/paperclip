import { expect, test, type Page } from "@playwright/test";
import { idle, json, send, setup } from "./agent-chat.shared";

const contacts = (page: Page) => page.getByRole("navigation", { name: "Agent conversations" });
const link = (page: Page, name: string) =>
  contacts(page).getByRole("link", { name: `Open chat with ${name}`, exact: true });

async function showList(page: Page) {
  await page.getByRole("button", { name: "Show chat list", exact: true }).click();
  await expect(link(page, "Alpha")).toHaveAttribute("aria-current", "page");
}

async function switchTo(page: Page, name: string) {
  await link(page, name).click();
  await expect(link(page, name)).toHaveAttribute("aria-current", "page");
}

test("Coordinator agent switching preserves drafts and opens one conversation only on send", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 2 });
  try {
    await page.goto(f.route);
    const editor = page.getByTestId("task-chat-composer-input").locator('[contenteditable="true"]');
    await editor.fill("Draft for Alpha");
    await showList(page);
    await switchTo(page, "Beta");
    await expect(editor).toHaveText("");
    await switchTo(page, "Alpha");
    await page.reload();
    await expect(editor).toContainText("Draft for Alpha");
    const chats = () => request.get(`/api/companies/${f.company.id}/chats`).then(json);
    expect(await chats()).toHaveLength(0);

    await send(page, "One message for Alpha");
    const saved = await idle(request, f.chatPath);
    await switchTo(page, "Beta");
    await switchTo(page, "Alpha");
    await expect(page.getByText("One message for Alpha", { exact: true })).toBeVisible();
    expect((await chats()).map((chat: { id: string }) => chat.id)).toEqual([saved.id]);
  } finally {
    await f.restore();
  }
});

test("secondary chat navigation preserves layout, unique conversations, history, and drafts", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 2 });
  try {
    // The Chat landing page lists contacts. It doesn't pick a conversation for the person.
    await page.goto(`/${f.company.issuePrefix}/chats`);
    await expect(link(page, "Alpha")).toBeVisible();
    await expect(contacts(page).locator('[aria-current="page"]')).toHaveCount(0);
    await link(page, "Alpha").click();
    await showList(page);
    const sidebar = page.getByRole("complementary", { name: "Chat contacts", exact: true });
    await expect(sidebar).toBeVisible();
    const bounds = await sidebar.boundingBox();
    const search = sidebar.getByRole("textbox", { name: "Search chats" });
    await search.fill("No matching agent");
    await expect(sidebar.getByText("No agents found", { exact: true })).toBeVisible();
    await search.fill("Beta");
    await expect(contacts(page).getByRole("link")).toHaveCount(1);
    await expect(link(page, "Beta")).toBeVisible();
    await search.press("Escape");
    await expect(contacts(page).getByRole("link")).toHaveCount(2);
    const editor = page.getByTestId("task-chat-composer-input").locator('[contenteditable="true"]');
    await editor.fill("Keep this draft");
    await switchTo(page, "Beta");
    await expect(editor).toHaveText("");
    expect(await sidebar.boundingBox()).toEqual(bounds);
    const beta = f.agents[1]!;
    const list = `/api/companies/${f.company.id}/chats`;
    expect(await json(await request.get(list))).toHaveLength(0);
    await send(page, "Keep this history");
    const saved = await idle(request, `${list}/${beta.id}`);
    await switchTo(page, "Alpha");
    await expect(editor).toContainText("Keep this draft");
    await switchTo(page, "Beta");
    await expect(page.getByText("Keep this history", { exact: true })).toBeVisible();
    expect(await json(await request.get(list))).toMatchObject([{ id: saved.id, conversationAgentId: beta.id }]);
    await json(await request.post(`/api/agents/${beta.id}/terminate`));
    await page.goto(`/${f.company.issuePrefix}/chats/${beta.id}`);
    await expect(page.getByText("Keep this history", { exact: true })).toBeVisible();
    await expect(link(page, "Alpha")).toBeVisible();
    await expect(link(page, "Beta")).toHaveCount(0);
    await page.reload();
    await expect(page.getByText("Keep this history", { exact: true })).toBeVisible();
    await expect(link(page, "Beta")).toHaveCount(0);
  } finally {
    await f.restore();
  }
});

test("chat list row kebab menu sits left of the pin and opens the agent configuration page", async ({ page, request }) => {
  const f = await setup(request, { agentCount: 2 });
  try {
    await page.goto(f.route);
    await showList(page);
    const menu = contacts(page).getByRole("button", { name: "More actions for Beta" });
    for (const action of ["Pin", "Unpin"]) {
      await link(page, "Beta").hover();
      const pin = contacts(page).getByRole("button", { name: `${action} Beta`, exact: true });
      await expect(menu).toBeVisible();
      await expect(pin).toBeVisible();
      const [left, right] = await Promise.all([menu.boundingBox(), pin.boundingBox()]);
      expect(left!.x + left!.width).toBeLessThanOrEqual(right!.x + 1);
      if (action === "Pin") await pin.click();
      else await expect(contacts(page).getByRole("button", { name: "Reorder pinned Beta" })).toBeVisible();
    }
    await menu.click();
    await page.getByRole("menuitem", { name: "Configure Beta", exact: true }).click();
    await expect(page).toHaveURL(/\/agents\/[^/]+\/runtime$/);
    await expect(page.getByRole("heading", { name: "Harness / Runtime", exact: true })).toBeVisible();
  } finally {
    await f.restore();
  }
});
