import { randomUUID } from "node:crypto";
import { expect, test, type APIResponse } from "@playwright/test";

async function json<T = Record<string, any>>(response: APIResponse): Promise<T> {
  expect(response.ok(), `${response.status()}: ${await response.text()}`).toBe(true);
  return response.json();
}

// A person gives a task to a new hire whose setup check fails. The red: the task said "is verifying, work stays queued
// until verification finishes" although nothing was going on any more, and its data asked for a Resume that is refused.
for (const [device, viewport] of Object.entries({ computer: { width: 1440, height: 1000 }, phone: { width: 390, height: 844 } })) {
  test(`${device}: a task says that its hire's check has stopped, and the repaired hire starts it by itself`, async ({ page }, testInfo) => {
    test.setTimeout(180_000);
    const api = page.request;
    const company = await json(await api.post("/api/companies", { data: { name: `Stopped check ${randomUUID()}` } }));
    const hire = await json(await api.post(`/api/companies/${company.id}/agents`, { data: {
      name: "New worker", role: "engineer", adapterType: "process", adapterConfig: { command: "/no/such/command" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
    } }));
    expect(hire).toMatchObject({ status: "paused", setupNotice: { state: "checking" } });
    const task = await json(await api.post(`/api/companies/${company.id}/issues`, { data: {
      title: "First task", status: "todo", assigneeAgentId: hire.id,
    } }));
    await expect.poll(async () => (await json(await api.get(`/api/agents/${hire.id}`))).setupNotice?.state, { timeout: 60_000 }).toBe("stopped");
    expect((await json(await api.get(`/api/issues/${task.id}`))).interruption).toMatchObject({ userAction: "agent_setup" });

    await page.route("**/api/announcements/current", route => route.fulfill({ json: null }));
    await page.setViewportSize(viewport);
    await page.goto(`/${company.issuePrefix}/issues/${task.identifier}`);
    const notice = page.getByTestId("issue-assignee-setup-stopped");
    await expect(notice).toContainText("New worker’s setup check has stopped.");
    await expect(page.getByText("Work stays queued until verification finishes.")).toHaveCount(0);
    await expect(page.getByRole("button", { name: "Resume agent", exact: true })).toHaveCount(0);
    await testInfo.attach("task", { body: await page.screenshot(), contentType: "image/png" });

    await notice.getByRole("link", { name: "Open agent" }).click();
    await expect(page.getByRole("button", { name: "Retry now", exact: true })).toBeVisible();

    await json(await api.patch(`/api/agents/${hire.id}`, { data: { adapterConfig: { command: "/bin/true" } } }));
    await expect.poll(async () => (await json<Array<Record<string, any>>>(await api.get(`/api/companies/${company.id}/heartbeat-runs?limit=20`)))
      .filter(run => run.agentId === hire.id && run.startedAt).length, { timeout: 60_000 }).toBeGreaterThan(0);
    await page.goto(`/${company.issuePrefix}/issues/${task.identifier}`);
    await expect(page.getByRole("heading", { name: "First task", exact: true }).first()).toBeVisible();
    await expect(notice).toHaveCount(0);
  });
}
