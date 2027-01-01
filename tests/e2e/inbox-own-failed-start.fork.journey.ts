import { randomUUID } from "node:crypto";
import { writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, test } from "@playwright/test";
import { json } from "./agent-chat.shared";

// A person creates a task, and its agent cannot start: the run ends with an error and nothing tries it again. The number at
// that person's Inbox says so, once, and it goes again when the person presses Retry and the work runs.
for (const width of [1280, 393]) test(`the Inbox counts a failed start on the person's own task until Retry runs it (${width}px)`, async ({ page, request }, info) => {
  test.setTimeout(150_000);
  await page.setViewportSize({ width, height: 852 });
  const repaired = join(tmpdir(), `repaired-${randomUUID()}`);
  const company = await json(await request.post("/api/companies", { data: { name: "Failed start" } }));
  const preferences = await json(await request.get("/api/workspace-preferences/me"));
  await page.route("**/api/workspace-preferences/me", route => route.fulfill({ json: { ...preferences, coordinatorWorkspaceEnabled: true } }));
  await page.route("**/api/announcements/current", route => route.fulfill({ json: null }));
  const agent = await json(await request.post(`/api/companies/${company.id}/agents`, { data: { name: "Draft helper", role: "engineer",
    adapterType: "process", adapterConfig: { command: "/bin/sh", args: ["-c", `test -e ${repaired} && sleep 45`] },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } } }));

  const inbox = page.getByRole("navigation", { name: width < 768 ? "Mobile navigation" : "Workspace navigation" }).locator('a[href$="/decisions"]');
  const number = inbox.locator('[data-slot="badge"]:visible, [data-slot="mobile-nav-badge"]:visible');
  const cards = page.locator("[data-attention-card]");
  await page.goto(`/${company.issuePrefix}/decisions`);
  await expect(page.getByText("You're caught up.", { exact: true })).toBeVisible({ timeout: 30_000 });
  await expect(number).toHaveCount(0);

  const task = await json(await request.post(`/api/companies/${company.id}/issues`, { data: { title: "Check the draft", status: "todo",
    assigneeAgentId: agent.id } }));
  await expect(number).toHaveText("1", { timeout: 60_000 });
  await expect(cards).toHaveCount(1);
  await expect(cards).toContainText("Check the draft");
  await page.screenshot({ path: info.outputPath("failed.png") });

  await writeFile(repaired, "");
  await page.goto(`/${company.issuePrefix}/issues/${task.identifier}`);
  await page.getByRole("button", { name: "Retry", exact: true }).click({ timeout: 30_000 });
  await expect.poll(async () => (await json(await request.get(`/api/companies/${company.id}/heartbeat-runs?limit=10`)))
    .some((run: { status: string }) => run.status === "running"), { timeout: 30_000 }).toBe(true);
  await page.goto(`/${company.issuePrefix}/decisions`);
  await expect(page.getByText("You're caught up.", { exact: true })).toBeVisible({ timeout: 30_000 });
  await expect(number).toHaveCount(0);
  await page.screenshot({ path: info.outputPath("running.png") });
});
