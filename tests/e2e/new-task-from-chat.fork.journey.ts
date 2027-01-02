import { expect, test } from "@playwright/test";
import { setup } from "./agent-chat.shared";

for (const mobile of [false, true]) {
  test(`New task selects the open chat's agent (mobile=${mobile})`, async ({ page, request }) => {
    if (mobile) await page.setViewportSize({ width: 390, height: 844 });
    const f = await setup(request, { agentCount: 2 });
    try {
      // The second agent isn't the default for this company.
      const other = f.agents[1]!;
      await page.goto(`/${f.company.issuePrefix}/chats/${other.id}`);
      await expect(page.getByTestId("task-chat-composer-input")).toBeVisible();
      await page.getByRole("button", { name: /^New task$/i }).first().click();
      const dialog = page.getByRole("dialog", { name: "New task", exact: true });
      await expect(dialog.getByTestId("task-chat-composer-assignee-label")).toHaveText(other.name);
    } finally {
      await f.restore();
    }
  });
}
