import { expect, test, type APIResponse, type Locator } from "@playwright/test";

async function json(response: APIResponse) {
  await expect(response).toBeOK();
  return response.json();
}

test("blocking a task shows one status change but keeps the person-block record", async ({ page, request }, testInfo) => {
  const company = await json(await request.post("/api/companies", { data: { name: "Launch team" } }));
  const api = `/api/companies/${company.id}`;
  const settings = "/api/instance/settings/experimental";
  const preferences = `${api}/workspace-preferences/me`;
  const { enableClassicTaskInterface } = await json(await request.get(settings));
  const { coordinatorWorkspaceEnabled } = await json(await request.get("/api/workspace-preferences/me"));

  async function checkActivity(name: string, list: Locator) {
    const change = list.getByText(/changed (the )?status from todo to blocked/);
    await expect(change).toHaveCount(1);
    await expect(change).toBeVisible();
    await expect(list).toContainText(/created/i);
    await list.scrollIntoViewIfNeeded();
    await expect(change).toBeInViewport();
    await page.screenshot({ path: testInfo.outputPath(`${name}.png`) });
    // Check all three loaded lists even when the marker leaks into more than one.
    expect.soft(await list.innerText(), name).not.toMatch(/issue[. ]blocked[ _]by[ _]person/i);
  }

  try {
    await json(await request.patch(settings, { data: { enableClassicTaskInterface: true } }));
    await json(await request.put(preferences, { data: { coordinatorWorkspaceEnabled: false } }));
    // An empty team would open the first-agent wizard over the dashboard.
    await json(await request.post(`${api}/agents`, {
      data: {
        name: "Editor",
        adapterType: "process",
        adapterConfig: { command: process.execPath, args: ["--version"] },
        runtimeConfig: { heartbeat: { enabled: false } },
      },
    }));
    const blocker = await json(await request.post(`${api}/issues`, {
      data: { title: "Approve release notes", status: "todo" },
    }));
    const task = await json(await request.post(`${api}/issues`, {
      data: { title: "Publish release notes", status: "todo", blockedByIssueIds: [blocker.id] },
    }));

    const root = `/${company.issuePrefix}`;
    await page.setViewportSize({ width: 1600, height: 960 });
    await page.goto(`${root}/issues/${task.identifier}`);
    await page.getByRole("main").getByRole("button", { name: "Change status (current: Todo)" }).click();
    await page.getByRole("dialog").getByRole("button", { name: /Blocked$/ }).click();
    await expect(page.getByRole("main").getByRole("button", { name: /^Change status \(current: Blocked/ })).toBeVisible();

    await page.getByRole("tab", { name: "Activity", exact: true }).click();
    await checkActivity("task", page.getByRole("region", { name: "Task run ledger" }));

    const events = await json(await request.get(`/api/issues/${task.id}/activity`));
    expect(events).toEqual(expect.arrayContaining([
      expect.objectContaining({ action: "issue.updated", details: expect.objectContaining({ status: "blocked" }) }),
      expect.objectContaining({ action: "issue.blocked_by_person", actorType: "user" }),
    ]));

    const filter = `entityType=issue&entityId=${task.id}`;
    await page.goto(`${root}/activity?${filter}`);
    await checkActivity("activity", page.getByRole("list", { name: "Audit activity" }));

    // Leave room for the full activity verb alongside the task title.
    await page.setViewportSize({ width: 2560, height: 1080 });
    await page.goto(`${root}/dashboard`);
    await checkActivity("dashboard", page.getByRole("heading", { name: "Recent Activity" }).locator(".."));

    const csv = await request.get(`${api}/audit/agent-actions.csv?actorScope=all&${filter}`);
    await expect(csv).toBeOK();
    expect(await csv.text()).toContain("issue.blocked_by_person");
  } finally {
    const [workspace, experimental] = await Promise.all([
      request.put(preferences, { data: { coordinatorWorkspaceEnabled } }).then(json),
      request.patch(settings, { data: { enableClassicTaskInterface } }).then(json),
    ]);
    expect(workspace).toMatchObject({ coordinatorWorkspaceEnabled });
    expect(experimental).toMatchObject({ enableClassicTaskInterface });
  }
});
