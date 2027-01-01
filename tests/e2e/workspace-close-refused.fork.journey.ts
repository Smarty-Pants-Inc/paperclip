import { execFileSync } from "node:child_process";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { expect, test, type APIResponse } from "@playwright/test";

// A person opens "Close workspace" and reads that close is ready. Before the press, somebody reopens the task. The server
// refuses, and the dialog has to say so instead of staying green. Runs alone: isolated workspaces are an instance setting.
const json = async (response: APIResponse) => {
  expect(response.ok(), await response.text()).toBe(true);
  return response.json();
};

for (const [device, viewport] of [["computer", { width: 1280, height: 900 }], ["phone", { width: 390, height: 844 }]] as const) {
  test(`a refused close shows in the dialog until it is opened again (${device})`, async ({ page, request }) => {
    test.setTimeout(120_000);
    await page.setViewportSize(viewport);
    const settings = "/api/instance/settings/experimental";
    const { enableIsolatedWorkspaces } = await json(await request.get(settings));
    await json(await request.patch(settings, { data: { enableIsolatedWorkspaces: true } }));
    const repo = await mkdtemp(path.join(tmpdir(), "close-refused-"));
    try {
      await writeFile(path.join(repo, "README.md"), "Example\n");
      const git = (...args: string[]) => execFileSync("git", ["-C", repo, "-c", "user.name=Example", "-c", "user.email=example@example.test", ...args], { stdio: "ignore" });
      git("init", "-b", "main");
      git("add", ".");
      git("commit", "-m", "Example");
      const company = await json(await request.post("/api/companies", { data: { name: `Refused close ${device} ${Date.now()}` } }));
      const project = await json(await request.post(`/api/companies/${company.id}/projects`, { data: {
        name: "Example project", status: "in_progress", workspace: { name: "Repository", cwd: repo, isPrimary: true },
        executionWorkspacePolicy: { enabled: true, defaultMode: "isolated_workspace", workspaceStrategy: { type: "git_worktree", baseRef: "main" } },
      } }));
      const agent = await json(await request.post(`/api/companies/${company.id}/agents`, { data: {
        name: "Example worker", role: "engineer", adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", ""] },
        runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
      } }));
      const task = await json(await request.post(`/api/companies/${company.id}/issues`, { data: {
        title: "Example task", status: "todo", projectId: project.id, assigneeAgentId: agent.id,
      } }));
      const workspaceId = async () => (await json(await request.get(`/api/issues/${task.id}`))).executionWorkspaceId;
      await expect.poll(workspaceId, { timeout: 60_000 }).toBeTruthy();
      await expect.poll(async () => (await json(await request.get(`/api/companies/${company.id}/heartbeat-runs`)))
        .filter((run: { status: string }) => ["queued", "running"].includes(run.status)).length, { timeout: 60_000 }).toBe(0);
      const setStatus = async (status: string) => json(await request.patch(`/api/issues/${task.id}`, { data: { status, assigneeAgentId: null } }));
      await setStatus("done");

      await page.goto(`/${company.issuePrefix}/execution-workspaces/${await workspaceId()}/configuration`);
      const open = page.getByRole("button", { name: "Close workspace" });
      await open.click();
      const dialog = page.getByRole("dialog");
      await expect(dialog.getByText("Close is ready")).toBeVisible();

      await setStatus("backlog");
      await dialog.getByRole("button", { name: "Close workspace" }).click();
      await expect(dialog.getByText("Failed to close workspace")).toBeVisible();
      await expect(dialog.getByText("This workspace is still linked to an open issue.")).toBeVisible();
      await expect(dialog.getByText("Close is ready")).toHaveCount(0);

      // Once the task is done again, a new opening starts afresh, and the press works.
      await setStatus("done");
      await dialog.getByRole("button", { name: "Cancel" }).click();
      await open.click();
      await expect(dialog.getByText("Close is ready")).toBeVisible();
      await dialog.getByRole("button", { name: "Close workspace" }).click();
      await expect(dialog).toHaveCount(0);
    } finally {
      await request.patch(settings, { data: { enableIsolatedWorkspaces } });
      await rm(repo, { recursive: true, force: true });
    }
  });
}
