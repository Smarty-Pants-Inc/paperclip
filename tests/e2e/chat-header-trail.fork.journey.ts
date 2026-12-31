import { expect, test, type Page } from "@playwright/test";
import { idle, send, setup } from "./agent-chat.shared";

// Ours. A chat opens alone, without the list beside it, so its header leads back to the list: "All chats > <agent>".
test.setTimeout(120_000);

const TEXT = "Is the plan ready?";

const expectMessages = (page: Page) =>
  expect(page.getByTestId("task-chat-history-content").getByText(TEXT, { exact: true }).last()).toBeVisible({ timeout: 45_000 });

async function expectTrail(page: Page, agentName: string) {
  await expectMessages(page);
  const trail = page.getByRole("navigation", { name: "breadcrumb" });
  await expect(trail.getByRole("listitem")).toHaveText(["All chats", agentName]);
  await expect(page).toHaveTitle(new RegExp(`^${agentName} • Chat • All chats • `));
  return trail.getByRole("link", { name: "All chats", exact: true });
}

for (const screen of [{ name: "desktop", width: 1280, height: 900 }, { name: "phone", width: 390, height: 844 }]) {
  test(`${screen.name}: an open chat shows "All chats > agent", and "All chats" opens the list`, async ({ page, request }, info) => {
    const f = await setup(request);
    const phone = screen.name === "phone";
    const sidebar = page.getByRole("navigation", { name: "Workspace navigation" });
    try {
      await page.setViewportSize(screen);
      await page.goto(f.route);
      await send(page, TEXT);
      await idle(request, f.chatPath);

      // Load the answered chat first: right after a reply its state still changes, and that sets the header once more.
      await page.goto(f.route);
      await expectMessages(page);

      // Opened from the sidebar with its messages already loaded, the chat appears at once with its page.
      await (phone ? page.getByRole("navigation", { name: "Mobile navigation" }) : sidebar).getByRole("link", { name: "Tasks", exact: true }).click();
      await expect(page.getByRole("heading", { name: "Tasks", exact: true })).toBeVisible(); // The chat has left the screen.
      if (phone) await page.getByRole("button", { name: /^Open sidebar/ }).click();
      await sidebar.getByRole("link", { name: f.agent.name, exact: true }).click();
      await expect(page).toHaveURL(/\/chats\/.+/);
      const allChats = await expectTrail(page, f.agent.name);
      await page.screenshot({ path: info.outputPath("open-chat.png") });

      await allChats.click();
      await expect(page).toHaveURL(new RegExp(`/${f.company.issuePrefix}/chats$`));
      await expect(page.locator("#main-content").getByRole("link", { name: new RegExp(f.agent.name) })).toBeVisible();

      // Opened by its address.
      await page.goto(f.route);
      await expectTrail(page, f.agent.name);
    } finally { await f.restore(); }
  });
}
