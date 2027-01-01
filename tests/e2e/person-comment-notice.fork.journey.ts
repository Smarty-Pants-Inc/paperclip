import { randomUUID } from "node:crypto";
import { test, expect } from "@playwright/test";
import { setup, json } from "./agent-chat.shared";

// A board member leaves a note. Only fixture tasks and the shared fixture's
// experimental settings are written; restore those settings after each flow.
for (const [form, width] of [["desktop", 1440], ["phone", 390]] as const) {
  for (const state of ["cancelled", "unassigned", "mentioned"] as const) {
    test(`a saved comment explains who did not start: ${state} (${form})`, async ({ page, request }, info) => {
      const f = await setup(request, { agentCount: 2 });
      try {
        await page.setViewportSize({ width, height: 844 });
        const task = await json(await request.post(`/api/companies/${f.company.id}/issues`, {
          data: { title: "Check the dates", status: state === "cancelled" ? "cancelled" : "todo",
            ...(state === "mentioned" ? { assigneeUserId: "local-board" } : {}) },
        }));
        await page.goto(`/${f.company.issuePrefix}/issues/${task.identifier}`);
        const editor = page.getByTestId("task-chat-composer-input").last().locator('[contenteditable="true"],textarea').first();
        await expect(editor).toBeVisible({ timeout: 30_000 });
        const marker = randomUUID();
        await editor.fill(state === "mentioned" ? `[@${f.agent.name}](agent://${f.agent.id}) ${marker}` : marker);
        await page.getByTestId("task-chat-composer-send").last().click();
        await expect.poll(async () => (await json(await request.get(`/api/issues/${task.id}/comments`)))
          .filter((note: { body: string }) => note.body.includes(marker)).length).toBe(1);
        const notice = page.getByTestId("task-comment-start-notice").last();
        await expect(notice).toContainText(state === "cancelled" ? "This task is cancelled." :
          state === "mentioned" ? "A mention does not start an agent." : "No agent is assigned.");
        await page.screenshot({ path: info.outputPath("notice.png") });
        if (state === "cancelled") {
          await notice.getByRole("button", { name: "Restore" }).click();
          await expect.poll(async () => (await json(await request.get(`/api/issues/${task.id}`))).status).toBe("todo");
        } else {
          await notice.getByRole("button", { name: "Choose an agent" }).click();
          await expect(page.getByRole("searchbox", { name: "Search assignees" })).toBeVisible();
          if (state === "unassigned") {
            await page.getByRole("option", { name: new RegExp(f.agent.name) }).click();
            await notice.getByRole("button", { name: "Assign task" }).click();
            await expect.poll(async () => (await json(await request.get(`/api/issues/${task.id}`))).assigneeAgentId).toBe(f.agent.id);
          }
        }
      } finally { await f.restore(); }
    });
  }
}
