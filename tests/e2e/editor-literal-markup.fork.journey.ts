import { expect, test } from "@playwright/test";

for (const [device, viewport] of [
  ["desktop", { width: 1440, height: 950 }],
  ["phone", { width: 390, height: 844 }],
] as const) {
  test.describe(device, () => {
    test.use({ viewport, isMobile: device === "phone", hasTouch: device === "phone" });

    test("opening the task body keeps example markup as editable text", async ({ page, request }) => {
      const companyResponse = await request.post("/api/companies", { data: { name: "Garden club" } });
      expect(companyResponse.ok()).toBe(true);
      const company = await companyResponse.json();
      const example = '<sample data-topic="garden">alpha</sample>';
      const taskResponse = await request.post(`/api/companies/${company.id}/issues`, {
        data: { title: "Planting plan", description: `Notebook ${example}\n\n* paper\n* pencil`, status: "backlog" },
      });
      expect(taskResponse.ok()).toBe(true);
      const task = await taskResponse.json();
      await page.goto(`/${company.issuePrefix}/issues/${task.identifier}`);

      const edit = page.getByRole("button", { name: "Edit body", exact: true });
      const menu = page.getByRole("button", { name: "Edit task brief" });
      await expect(edit.or(menu).first()).toBeVisible({ timeout: 30_000 });
      if (await edit.isVisible()) {
        await edit.click();
      } else {
        await menu.click();
        await page.getByRole("menuitem", { name: "Edit body" }).click();
      }

      const editor = page.getByTestId("task-pinned-body").locator('[contenteditable="true"]').first();
      await expect(editor).toBeEditable();
      await expect(editor).toContainText(example);
      await expect(editor.locator("sample")).toHaveCount(0);
      await expect(editor.getByRole("listitem")).toHaveText(["paper", "pencil"]);
    });
  });
}
