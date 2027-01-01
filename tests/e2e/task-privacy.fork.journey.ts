import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { createRequire } from "node:module";
import path from "node:path";
import { expect, test, type APIRequestContext, type APIResponse } from "@playwright/test";
import { createLocalAgentJwt } from "../../server/src/agent-auth-jwt";

async function json(response: APIResponse) {
  expect(response.ok(), `${response.status()} ${response.url()}`).toBe(true);
  return response.json();
}

// Bind a test agent's run to the source task in the disposable instance. Let the
// create endpoint derive the privacy link for its standalone task (no parent).
async function createFromRun(api: APIRequestContext, companyId: string, issueId: string) {
  const createAgent = async (name: string) => json(await api.post(`/api/companies/${companyId}/agents`, { data: {
    name, role: "engineer", adapterType: "process", adapterConfig: { command: "true" },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } },
  } }));
  await createAgent("Primary");
  const agent = await createAgent("Task author");
  const config = JSON.parse(await readFile(process.env.PAPERCLIP_E2E_SERVER_CONFIG!, "utf8"));
  const postgres = createRequire(path.resolve("packages/db/package.json"))("postgres");
  const sql = postgres(config.database.connectionString, { max: 1 });
  const runId = randomUUID();
  try {
    await sql`insert into heartbeat_runs (id, company_id, agent_id, scope_kind, issue_id, status, started_at)
      values (${runId}, ${companyId}, ${agent.id}, 'issue', ${issueId}, 'running', now())`;
    const token = createLocalAgentJwt(agent.id, companyId, "process", runId);
    expect(token).toBeTruthy();
    const headers = { Authorization: `Bearer ${token}`, "X-Paperclip-Run-Id": runId };
    expect((await api.get(`/api/issues/${issueId}/privacy-constraints`, { headers })).status()).toBe(403);
    const task = await json(await api.post(`/api/companies/${companyId}/issues`, {
      headers, data: { title: "From the source run", parentId: null, status: "backlog" },
    }));
    expect(task.parentId).toBeNull();
    return task;
  } finally {
    await sql`update heartbeat_runs set status = 'succeeded', finished_at = now() where id = ${runId}`;
    await sql.end();
  }
}

for (const [name, viewport] of Object.entries({ desktop: { width: 1280, height: 900 }, phone: { width: 390, height: 844 } })) {
  test.describe(name, () => {
    test.use({ viewport, serviceWorkers: "block", isMobile: name === "phone", hasTouch: name === "phone" });
    test("Make private previews only tasks that will change, including tasks created from a run", async ({ page }) => {
      const api = page.request;
      const company = await json(await api.post("/api/companies", { data: { name: `Privacy ${randomUUID()}` } }));
      const create = async (title: string, parentId?: string) => json(await api.post(`/api/companies/${company.id}/issues`, {
        data: { title, parentId, status: "backlog" },
      }));
      const root = await create("Source task");
      const child = await create("Child", root.id);
      const grandchild = await create("Grandchild", child.id);
      expect(grandchild.parentId).toBe(child.id);
      const standalone = await createFromRun(api, company.id, root.id);
      const tree = [root, child, grandchild, standalone];
      const visibility = () => Promise.all(tree.map(async ({ id }) => (await json(await api.get(`/api/issues/${id}`))).visibility));
      const menu = page.getByRole("button", { name: "More task actions" });
      const dialog = page.getByRole("alertdialog", { name: "Make this task private?" });
      const cancel = dialog.getByRole("button", { name: "Keep public" });
      const confirm = dialog.getByRole("button", { name: "Make private" });
      const start = async () => {
        await menu.click();
        await page.getByRole("button", { name: "Make private", exact: true }).click();
      };
      const preview = `/api/issues/${root.id}/privacy-constraints`;
      let checks = 0;
      page.on("request", req => { if (req.url().endsWith(preview)) checks++; });
      await page.goto(`/${company.issuePrefix}/issues/${root.identifier}`);
      await expect(menu).toBeVisible();
      expect(checks).toBe(0);
      await start();
      await expect(dialog).toContainText("3 other tasks become private too: its subtasks and the tasks created from it, at every level.");
      expect(checks).toBe(1);
      await cancel.click();
      expect(await visibility()).toEqual(["open", "open", "open", "open"]);

      await json(await api.patch(`/api/issues/${standalone.id}`, { data: { visibility: "private" } }));
      await start();
      await expect(dialog).toContainText("2 other tasks become private too:");
      await cancel.click();
      await json(await api.patch(`/api/issues/${standalone.id}`, { data: { visibility: "open" } }));
      await start();
      await expect(dialog).toContainText("3 other tasks become private too:");
      await confirm.click();
      await expect(page.getByText("Task is now private. So are its subtasks and the tasks created from it.", { exact: true }).first()).toBeVisible();
      expect(await visibility()).toEqual(["private", "private", "private", "private"]);

      await menu.click();
      await page.getByRole("button", { name: "Make public", exact: true }).click();
      await page.getByRole("alertdialog").getByRole("button", { name: "Make public" }).click();
      await expect(page.getByText("Task is now public", { exact: true }).first()).toBeVisible();
      expect(await visibility()).toEqual(["open", "private", "private", "private"]);
      await start();
      await expect(page.getByText("Task is now private", { exact: true }).first()).toBeVisible();
      await expect(dialog).toHaveCount(0);
    });

    test("a leaf needs no confirmation; an unreadable preview still asks", async ({ page }) => {
      const api = page.request;
      const company = await json(await api.post("/api/companies", { data: { name: `Preview ${randomUUID()}` } }));
      const issues = `/api/companies/${company.id}/issues`;
      const task = await json(await api.post(issues, { data: { title: "No children" } }));
      await page.goto(`/${company.issuePrefix}/issues/${task.identifier}`);
      const start = async () => {
        await page.getByRole("button", { name: "More task actions" }).click();
        await page.getByRole("button", { name: "Make private", exact: true }).click();
      };
      const dialog = page.getByRole("alertdialog");
      await page.route(`**/api/issues/${task.id}/privacy-constraints`, route => route.abort(), { times: 1 });
      await start();
      await expect(dialog).toContainText("Its subtasks, and tasks created from it, become private too, at every level.");
      await dialog.getByRole("button", { name: "Keep public" }).click();
      await start();
      await expect(page.getByText("Task is now private", { exact: true }).first()).toBeVisible();
      await expect(dialog).toHaveCount(0);
      await json(await api.patch(`/api/issues/${task.id}`, { data: { visibility: "open" } }));
      await json(await api.post(issues, { data: { title: "Only child", parentId: task.id } }));
      await page.reload();
      await start();
      await expect(dialog).toContainText("1 other task becomes private too: a subtask, or a task created from this one.");
    });
  });
}
