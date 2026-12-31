import { randomUUID } from "node:crypto";
import path from "node:path";
import { expect, test, type APIResponse, type Locator, type Page } from "@playwright/test";
import { authenticatedServer } from "./helpers/authenticated-server";

// A person's block saves the status change and a mark for a live run. A list shows the mark only where no other row
// says "blocked": for a person who may only view, and after a plugin's update. The mark has these words in the lists.
const RAW_MARK = /issue[. ]blocked[ _]by[ _]person/i;
type Task = { identifier: string; title: string };
const markLine = ({ identifier, title }: Task) => new RegExp(`blocked\\s+(the issue|${identifier}|${title})`, "gi");

async function json(response: APIResponse) {
  await expect(response).toBeOK();
  return response.json();
}

test("blocking a task shows one line for it in each list, and keeps the person-block record", async ({ page, request }, testInfo) => {
  const company = await json(await request.post("/api/companies", { data: { name: "Launch team" } }));
  const api = `/api/companies/${company.id}`;
  const settings = "/api/instance/settings/experimental";
  const preferences = `${api}/workspace-preferences/me`;
  const { enableClassicTaskInterface } = await json(await request.get(settings));
  const { coordinatorWorkspaceEnabled } = await json(await request.get("/api/workspace-preferences/me"));

  async function checkActivity(name: string, list: Locator, task: Task) {
    const change = list.getByText(/changed (the )?status from todo to blocked/);
    await expect(change).toHaveCount(1);
    await expect(change).toBeVisible();
    await expect(list).toContainText(/created/i);
    await list.scrollIntoViewIfNeeded();
    await expect(change).toBeInViewport();
    await page.screenshot({ path: testInfo.outputPath(`${name}.png`) });
    // Check all three loaded lists even when the marker leaks into more than one.
    const text = await list.innerText();
    expect.soft(text, name).not.toMatch(RAW_MARK);
    expect.soft(text, name).not.toMatch(markLine(task));
  }
  /** The plugin's update does not name the status, so the mark is the line that says it. */
  async function checkPluginBlock(name: string, list: Locator, task: Task) {
    await expect(list).toContainText(/created/i);
    await page.screenshot({ path: testInfo.outputPath(`${name}.png`) });
    expect.soft((await list.innerText()).match(markLine(task)) ?? [], name).toHaveLength(1);
  }
  let pluginId: string | null = null;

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
    await checkActivity("task", page.getByRole("region", { name: "Task run ledger" }), task);

    const events = await json(await request.get(`/api/issues/${task.id}/activity`));
    expect(events).toEqual(expect.arrayContaining([
      expect.objectContaining({ action: "issue.updated", details: expect.objectContaining({ status: "blocked" }) }),
      expect.objectContaining({ action: "issue.blocked_by_person", actorType: "user" }),
    ]));

    const filter = `entityType=issue&entityId=${task.id}`;
    await page.goto(`${root}/activity?${filter}`);
    await checkActivity("activity", page.getByRole("list", { name: "Audit activity" }), task);

    // Leave room for the full activity verb alongside the task title.
    await page.setViewportSize({ width: 2560, height: 1080 });
    await page.goto(`${root}/dashboard`);
    await checkActivity("dashboard", page.getByRole("heading", { name: "Recent Activity" }).locator(".."), task);

    const csv = await request.get(`${api}/audit/agent-actions.csv?actorScope=all&${filter}`);
    await expect(csv).toBeOK();
    expect(await csv.text()).toContain("issue.blocked_by_person");

    const other = await json(await request.post(`${api}/issues`, { data: { title: "Order the cake", status: "todo" } }));
    const plugin = await json(await request.post("/api/plugins/install", {
      data: { packageName: path.resolve("tests/e2e/fixtures/block-as-person-plugin"), isLocalPath: true },
    }));
    pluginId = plugin.id;
    await expect(async () => {
      await json(await request.post(`/api/plugins/${plugin.id}/actions/block`, {
        data: { companyId: company.id, params: { issueId: other.id, companyId: company.id, userId: "local-board" } },
      }));
    }, "the plugin's worker has started").toPass({ timeout: 30_000 });
    expect((await json(await request.get(`/api/issues/${other.id}`))).status).toBe("blocked");
    await page.goto(`${root}/dashboard`);
    await checkPluginBlock("plugin-dashboard", page.getByRole("heading", { name: "Recent Activity" }).locator(".."), other);
    await page.goto(`${root}/activity?entityType=issue&entityId=${other.id}`);
    await checkPluginBlock("plugin-activity", page.getByRole("list", { name: "Audit activity" }), other);
    await page.goto(`${root}/issues/${other.identifier}`);
    await page.getByRole("tab", { name: "Activity", exact: true }).click();
    await checkPluginBlock("plugin-task", page.getByRole("region", { name: "Task run ledger" }), other);
  } finally {
    if (pluginId) await json(await request.delete(`/api/plugins/${pluginId}?purge=true`));
    const [workspace, experimental] = await Promise.all([
      request.put(preferences, { data: { coordinatorWorkspaceEnabled } }).then(json),
      request.patch(settings, { data: { enableClassicTaskInterface } }).then(json),
    ]);
    expect(workspace).toMatchObject({ coordinatorWorkspaceEnabled });
    expect(experimental).toMatchObject({ enableClassicTaskInterface });
  }
});

test("a person who may only view still reads that a task was blocked", async ({ browser }, testInfo) => {
  test.setTimeout(150_000);
  const server = await authenticatedServer();
  const { origin } = server;
  const admin = await browser.newPage({ viewport: { width: 1440, height: 900 } });
  const viewer = await browser.newPage({ viewport: { width: 1440, height: 900 } });
  const send = async (page: Page, method: "post" | "patch", route: string, data: object = {}) => {
    const response = await page.request[method](`${origin}/api/${route}`, { headers: { Origin: origin }, data });
    expect(response.ok(), `${method} ${route.split("/")[0]}: ${response.status()}`).toBe(true);
    return response.json();
  };
  const signUp = (page: Page, name: string) =>
    send(page, "post", "auth/sign-up/email", { name, email: `${randomUUID()}@example.test`, password: randomUUID() });
  try {
    expect(await server.ready).toEqual(["ready"]);
    await signUp(admin, "Ari Admin");
    await send(admin, "post", "bootstrap/claim");
    const company = await send(admin, "post", "companies", { name: "Launch team" });
    const invite = await send(admin, "post", `companies/${company.id}/invites`, { allowedJoinTypes: "human", humanRole: "viewer" });
    await signUp(viewer, "Vera Viewer");
    await send(viewer, "post", `invites/${invite.token}/accept`, { requestType: "human" });
    const blocker = await send(admin, "post", `companies/${company.id}/issues`, { title: "Approve release notes", status: "todo" });
    const task = await send(admin, "post", `companies/${company.id}/issues`, { title: "Publish release notes", status: "todo" });
    await send(admin, "patch", `issues/${task.id}`, { status: "blocked", blockedByIssueIds: [blocker.id] });

    const open = async (page: Page, name: string) => {
      await page.goto(`${origin}/${company.issuePrefix}/activity`);
      const list = page.getByRole("list", { name: "Audit activity" });
      await expect(list).toContainText(task.identifier, { timeout: 45_000 });
      await page.screenshot({ path: testInfo.outputPath(`${name}.png`) });
      return list.innerText();
    };
    for (const [size, viewport] of [["computer", { width: 1440, height: 900 }], ["phone", { width: 390, height: 844 }]] as const) {
      await viewer.setViewportSize(viewport);
      const seen = await open(viewer, `viewer-${size}`);
      expect.soft(seen, `${size}: no details for a viewer`).not.toMatch(/changed status/);
      expect.soft(seen.match(markLine(task)) ?? [], `${size}: one line says it`).toHaveLength(1);
      await admin.setViewportSize(viewport);
      const full = await open(admin, `admin-${size}`);
      expect.soft(full.match(/changed status from todo to blocked/g) ?? [], `${size}: the admin's line`).toHaveLength(1);
      expect.soft(full, `${size}: and no second one`).not.toMatch(markLine(task));
    }
  } finally {
    await Promise.all([admin.close(), viewer.close()]);
    await server.stop();
  }
});
