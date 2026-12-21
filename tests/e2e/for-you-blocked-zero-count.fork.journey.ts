import { expect, test, type APIResponse } from "@playwright/test";

async function json(response: APIResponse) {
  expect(response.ok(), `${response.status()} ${await response.text()}`).toBe(true);
  return response.json();
}

test("For you does not show a zero blocked-task count for a blocked task that blocks nothing", async ({ page, request }) => {
  const company = await json(await request.post("/api/companies", { data: { name: "For you zero count check" } }));
  // The workspace choice belongs to the person, not the company: restore it so later specs keep their workspace.
  const { coordinatorWorkspaceEnabled } = await json(await request.get("/api/workspace-preferences/me"));
  try {
    // The classic For you row renders the server's whyNow line directly, so this
    // is the real browser surface where a zero-count blocker string appears.
    await json(await request.put(`/api/companies/${company.id}/workspace-preferences/me`, {
      data: { coordinatorWorkspaceEnabled: false },
    }));
    const task = await json(await request.post(`/api/companies/${company.id}/issues`, {
      data: { title: "Made-up blocked task with no dependents", status: "blocked" },
    }));

    await page.setViewportSize({ width: 1280, height: 900 });
    await page.goto(`/${company.issuePrefix}/decisions`);
    const forYouTab = page.getByRole("tab", { name: /^For you/ });
    await expect(forYouTab).toBeVisible();
    await expect(forYouTab).toHaveAttribute("aria-selected", "true");

    const row = page.locator("[data-attention-row]").filter({ hasText: task.title });
    await expect(row).toBeVisible();
    await expect(row.getByText(/Blocks 0 tasks/)).toHaveCount(0);
    await expect(row.getByText("Needs human attention.", { exact: true })).toBeVisible();
  } finally {
    await request.put(`/api/companies/${company.id}/workspace-preferences/me`, { data: { coordinatorWorkspaceEnabled } })
      .catch(() => undefined);
    await request.delete(`/api/companies/${company.id}`).catch(() => undefined);
  }
});
