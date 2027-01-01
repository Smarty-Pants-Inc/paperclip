import { randomUUID } from "node:crypto";
import { expect, test, type APIResponse } from "@playwright/test";

// Everybody is stopped, and one agent has to stay stopped when the others go on.
// A person keeps it paused on its page, sees that it worked, and no page offers a
// resume that would undo it. Agents only hold a script that is never started.

async function json<T = Record<string, any>>(response: APIResponse): Promise<T> {
  expect(response.ok(), `${response.status()}: ${await response.text()}`).toBe(true);
  return response.json();
}

for (const [device, viewport] of [["computer", { width: 1280, height: 900 }], ["phone", { width: 390, height: 844 }]] as const) {
  test(`${device}: one agent is kept paused while everybody is stopped, and only that one stays paused`, async ({ browser, request, baseURL }, testInfo) => {
    const company = await json(await request.post("/api/companies", { data: { name: `Keep paused ${randomUUID()}` } }));
    const hire = async (name: string) => json(await request.post(`/api/companies/${company.id}/agents`, { data: {
      name, role: "engineer", adapterType: "process", adapterConfig: { command: "/usr/bin/false" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
    } }));
    const kept = await hire("Report writer");
    const other = await hire("Inbox helper");
    const task = await json(await request.post(`/api/companies/${company.id}/issues`, { data: {
      title: "Write the weekly report", status: "backlog", assigneeAgentId: kept.id,
    } }));
    const server = async (id: string) => {
      const agent = await json(await request.get(`/api/agents/${id}`));
      return { state: agent.lifecycleState as string, holds: agent.lifecycleHolds as string[] };
    };
    const everybody = async (action: "emergency-stop" | "emergency-resume") =>
      json(await request.post(`/api/companies/${company.id}/${action}`, { data: { reason: "a test" } }));

    const context = await browser.newContext({ baseURL, viewport, isMobile: device === "phone", hasTouch: device === "phone" });
    const agentPage = await context.newPage();
    const taskPage = await context.newPage();
    const header = agentPage.locator("header.agent-character-header");
    const pill = header.locator('.agent-pause-status [data-active="true"]');
    const menu = agentPage.locator('[data-slot="popover-content"]');
    const item = (name: string) => menu.getByRole("button", { name, exact: true });
    const openMenu = () => header.getByRole("button", { name: "Open actions for Report writer" }).click();
    const notice = taskPage.getByTestId("issue-assignee-paused-notice");
    const noResumeOnTask = taskPage.getByRole("button", { name: "Resume agent", exact: true });
    const picture = async (page: typeof agentPage, name: string) => {
      const path = testInfo.outputPath(`${name}.png`);
      await page.screenshot({ path });
      await testInfo.attach(name, { path, contentType: "image/png" });
    };
    try {
      // Both pages are open before the stop, and nobody reloads them.
      await taskPage.goto(`/${company.issuePrefix}/issues/${task.identifier}`);
      await expect(taskPage.getByRole("heading", { name: task.title, exact: true }).first()).toBeVisible({ timeout: 30_000 });
      await agentPage.goto(`/${company.issuePrefix}/agents/${kept.id}`);
      await openMenu();
      await expect(item("Pause")).toBeEnabled();
      await agentPage.keyboard.press("Escape");

      await everybody("emergency-stop");

      await openMenu();
      await expect(item("Keep paused")).toBeEnabled();
      await expect(item("Resume")).toHaveCount(0);
      await expect(item("Run now")).toBeDisabled();
      await picture(agentPage, `${device}-1-keep-paused`);
      await taskPage.bringToFront();
      await expect(notice).toContainText("Report writer is paused.");
      await expect(notice).toContainText("All agents are paused. Your messages are saved.");
      await expect(noResumeOnTask).toHaveCount(0);
      await picture(taskPage, `${device}-2-task-all-paused`);

      await agentPage.bringToFront();
      await item("Keep paused").click();
      await expect(pill).toHaveText("Stays paused");
      await expect.poll(async () => (await server(kept.id)).holds).toEqual(["company_paused", "manual"]);
      await openMenu();
      await expect(item("Resume")).toBeDisabled();
      await expect(item("Keep paused")).toHaveCount(0);
      await picture(agentPage, `${device}-3-stays-paused`);
      await agentPage.keyboard.press("Escape");
      await taskPage.bringToFront();
      await expect(notice).toContainText("Report writer stays paused,");
      await expect(notice).toContainText("also when the others go on.");
      await expect(noResumeOnTask).toHaveCount(0);
      await picture(taskPage, `${device}-4-task-stays-paused`);

      await everybody("emergency-resume");

      await expect.poll(async () => (await server(other.id)).state).toBe("ready");
      expect(await server(kept.id)).toEqual({ state: "paused", holds: ["manual"] });
      // With nobody stopped, the pages are as they always were.
      await expect(noResumeOnTask).toBeVisible();
      await agentPage.bringToFront();
      await expect(pill).toHaveText("Paused");
      await openMenu();
      await expect(item("Resume")).toBeEnabled();
      await expect(item("Run now")).toBeEnabled();
      await picture(agentPage, `${device}-5-after-start`);
    } finally {
      await context.close();
      await request.patch(`/api/companies/${company.id}`, { data: { status: "archived" }, timeout: 5_000 }).catch(() => {});
    }
  });
}
