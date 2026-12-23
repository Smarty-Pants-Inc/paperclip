import { expect, test } from "@playwright/test";
import { json } from "./agent-chat.shared";

// A person's block saves two records: the status change, and a mark that a working run reads when it ends.
// A reader sees one line for it, the status change. The mark stays in the activity API.
const MARK = "issue.blocked_by_person";
const MARK_TEXT = /issue[ .]blocked[ _]by[ _]person/i;
// Each list draws both records from one answer. When the status line is there, the mark would be there too.
const SHOWN = { timeout: 2_000 };

test("a person's block shows one line in the task's history, and its saved mark stays in the API", async ({ page, request }, testInfo) => {
  const company = await json(await request.post("/api/companies", { data: { name: "One line for a block" } }));
  // Only the classic task page has an Activity tab. Its settings belong to the instance and to the person, not to the
  // company, so this journey runs serially and restores them.
  const settings = "/api/instance/settings/experimental";
  const { enableClassicTaskInterface } = await json(await request.get(settings));
  const preferences = `/api/companies/${company.id}/workspace-preferences/me`;
  const { coordinatorWorkspaceEnabled } = await json(await request.get("/api/workspace-preferences/me"));
  try {
    await json(await request.patch(settings, { data: { enableClassicTaskInterface: true } }));
    await json(await request.put(preferences, { data: { coordinatorWorkspaceEnabled: false } }));
    const create = async (title: string) => json(await request.post(`/api/companies/${company.id}/issues`, { data: { title, status: "todo" } }));
    const task = await create("Order the new sign");
    // The status menu can block a task only while it waits for something.
    const text = await create("Agree the text of the sign");
    await json(await request.patch(`/api/issues/${task.id}`, { data: { blockedByIssueIds: [text.id] } }));
    expect((await json(await request.get(`/api/issues/${task.id}`))).status, "nothing has blocked the task yet").toBe("todo");

    await page.setViewportSize({ width: 1440, height: 900 });
    await page.goto(`/${company.issuePrefix}/issues/${task.identifier}`);
    await page.getByRole("button", { name: /^Change status/, disabled: false }).first().click();
    await page.getByRole("button", { name: /Blocked$/ }).click();
    const saved = async () => (await json(await request.get(`/api/issues/${task.id}/activity`)))
      .filter((event: { action: string; details: { status?: string } | null }) => event.action === MARK || event.details?.status === "blocked")
      .map((event: { action: string }) => event.action)
      .sort();
    await expect.poll(saved, { message: "the block saves its status change and its mark" }).toEqual([MARK, "issue.updated"]);

    await page.reload();
    await page.getByRole("tab", { name: "Activity" }).click();
    const history = page.getByRole("region", { name: "Task run ledger" });
    await expect(history.getByText("changed the status from todo to blocked")).toHaveCount(1);
    await page.screenshot({ path: testInfo.outputPath("task-history.png") });
    await expect.soft(history.getByText(MARK_TEXT), "the task's history").toHaveCount(0, SHOWN);

    await page.goto(`/${company.issuePrefix}/activity?entityType=issue&entityId=${task.id}`);
    const activity = page.getByRole("list", { name: "Audit activity" });
    await expect(activity.getByText("changed status from todo to blocked on")).toHaveCount(1);
    await page.screenshot({ path: testInfo.outputPath("activity-page.png") });
    await expect.soft(activity.getByText(MARK_TEXT), "the Activity page").toHaveCount(0, SHOWN);

    await page.goto(`/${company.issuePrefix}/dashboard`);
    await expect(page.getByText("changed status from todo to blocked on")).toHaveCount(1);
    await page.screenshot({ path: testInfo.outputPath("dashboard.png"), fullPage: true });
    await expect.soft(page.getByText(MARK_TEXT), "the dashboard's recent activity").toHaveCount(0, SHOWN);

    expect(await saved(), "both records are still in the task's activity API").toEqual([MARK, "issue.updated"]);
  } finally {
    await request.patch(settings, { data: { enableClassicTaskInterface } }).catch(() => undefined);
    await request.put(preferences, { data: { coordinatorWorkspaceEnabled } }).catch(() => undefined);
    await request.delete(`/api/companies/${company.id}`).catch(() => undefined);
  }
});
