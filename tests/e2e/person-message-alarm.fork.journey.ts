import { randomUUID } from "node:crypto";
import { expect, test, type APIResponse, type Page } from "@playwright/test";

// A person's message that no turn has received after a minute: HQ notices by itself, and the task's page says why. While somebody
// has paused the agent or the task, the page says who and since when instead.
async function json<T = Record<string, any>>(response: APIResponse): Promise<T> {
  expect(response.ok(), `${response.status()}: ${await response.text()}`).toBe(true);
  return response.json();
}
/** What this step looked like, kept with the run. */
async function picture(page: Page, name: string) {
  const path = test.info().outputPath(`${name}.png`);
  await page.screenshot({ path });
  await test.info().attach(name, { path, contentType: "image/png" });
}
const PHONE = { width: 390, height: 844 };

async function team(page: Page) {
  const api = page.request;
  const company = await json(await api.post("/api/companies", { data: { name: `Waiting message ${randomUUID()}` } }));
  const hire = async (name: string, script: string, reportsTo?: string) => json(await api.post(`/api/companies/${company.id}/agents`, { data: {
    name, role: "engineer", adapterType: "process", adapterConfig: { command: "/bin/sh", args: ["-c", script] }, ...(reportsTo ? { reportsTo } : {}),
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } } } }));
  const lead = await hire("Lead", "echo seen");
  await page.route("**/api/announcements/current", route => route.fulfill({ json: null }));
  return { api, company, hire, lead };
}

test("a message whose turn broke off says so on the page, and the agent's lead hears of it", async ({ page, browser }) => {
  test.setTimeout(240_000);
  const { api, company, hire, lead } = await team(page);
  // Its turn breaks off without a reply. That wait stands still in the thread, whatever starts how soon: while an agent is at work on the
  // task, the message lies in the box above the input instead.
  const worker = await hire("Worker", "echo working; exit 1", lead.id);
  const waiting = await json(await api.post(`/api/companies/${company.id}/issues`, { data: { title: "Count the boxes", status: "backlog", assigneeAgentId: worker.id } }));
  const message = await json(await api.post(`/api/issues/${waiting.id}/comments`, { data: { body: "How many are blue?", clientRequestId: randomUUID() } }));

  await page.goto(`/${company.issuePrefix}/issues/${waiting.identifier}`);
  await expect(page.getByText("How many are blue?").first()).toBeVisible({ timeout: 30_000 });
  const line = page.getByTestId("task-chat-waiting-reason");
  await expect(line).toHaveCount(0);
  await expect(line).toContainText("A turn had read it, but broke off without an answer. No other turn is at work or planned.", { timeout: 100_000 });
  await picture(page, "waiting-desktop");
  await page.setViewportSize(PHONE);
  await expect(line).toBeVisible();
  expect(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth)).toBe(true);
  await picture(page, "waiting-phone");

  // The classic view says it, too. Only this second browser turns it on: the switches are the whole server's and the person's, and
  // other flows run beside this one. The first browser keeps its own answer to them.
  const second = await browser.newContext({ baseURL: test.info().project.use.baseURL, viewport: { width: 1280, height: 800 } });
  const classic = await second.newPage();
  const views = { "/api/instance/settings/experimental": { enableClassicTaskInterface: true, enableStreamlinedUi: false }, "/api/workspace-preferences/me": { coordinatorWorkspaceEnabled: false } };
  for (const [url, on] of Object.entries(views)) { const saved = await json(await api.get(url)); await classic.route(`**${url}`, route => route.fulfill({ json: { ...saved, ...on } })); }
  await classic.route("**/api/announcements/current", route => route.fulfill({ json: null }));
  await classic.goto(`/${company.issuePrefix}/issues/${waiting.identifier}`);
  await expect(classic.getByTestId("issue-chat-waiting-reason")).toContainText("A turn had read it, but broke off without an answer. No other turn is at work or planned.", { timeout: 15_000 });
  await classic.getByTestId("issue-chat-waiting-reason").evaluate(line => line.scrollIntoView({ block: "center" }));
  await picture(classic, "waiting-classic");
  await second.close();

  const noted = (await json<Array<Record<string, any>>>(await api.get(`/api/issues/${waiting.id}/activity?view=recent`))).filter(event => event.action.startsWith("issue.person_message_"));
  expect(noted.map(event => [event.details.step, event.details.messageId])).toEqual([["broke", message.id]]);
  // The lead has one task about it, without the person's words.
  const told = (await json<Array<Record<string, any>>>(await api.get(`/api/companies/${company.id}/issues?assigneeAgentId=${lead.id}`))).filter(issue => issue.originKind === "person_message_alarm");
  expect(told.map(issue => issue.title)).toEqual(["A person's message to Worker waits"]);
  expect(JSON.stringify(told)).not.toContain("How many are blue");
});

test("the page says who paused the agent or the task, and since when", async ({ page }) => {
  test.setTimeout(120_000);
  const { api, company, hire, lead } = await team(page);
  const worker = await hire("Worker", "echo working", lead.id);
  const task = await json(await api.post(`/api/companies/${company.id}/issues`, { data: { title: "Count the boxes", status: "backlog", assigneeAgentId: worker.id } }));
  await json(await api.post(`/api/agents/${worker.id}/pause`, { data: {} }));
  await page.goto(`/${company.issuePrefix}/issues/${task.identifier}`);
  const notice = page.getByTestId("issue-assignee-paused-notice");
  const line = /Paused by you on [A-Z][a-z]{2} \d{1,2}, \d{4}, \d{1,2}:\d{2} [AP]M\./;
  await expect(notice).toContainText(line, { timeout: 30_000 });
  await picture(page, "agent-paused-desktop");
  await page.setViewportSize(PHONE);
  await expect(notice).toContainText(line);
  await picture(page, "agent-paused-phone");

  await json(await api.post(`/api/agents/${worker.id}/resume`, { data: {} }));
  await json(await api.post(`/api/issues/${task.id}/tree-holds`, { data: { mode: "pause" } }));
  await page.reload();
  const takeover = page.getByTestId("paused-composer-takeover");
  await expect(takeover).toContainText(line, { timeout: 30_000 });
  await picture(page, "task-paused-phone");
  await page.setViewportSize({ width: 1280, height: 800 });
  await expect(takeover).toContainText(line);

  // On a task below, the page names the pause of the one above in the same way.
  const below = await json(await api.post(`/api/companies/${company.id}/issues`, { data: { title: "Count the blue boxes", status: "backlog", parentId: task.id, assigneeAgentId: worker.id } }));
  await page.goto(`/${company.issuePrefix}/issues/${below.identifier}`);
  await expect(takeover).toContainText(line, { timeout: 30_000 });
  await picture(page, "above-paused-desktop");
  await page.setViewportSize(PHONE);
  await expect(takeover).toContainText(line);
  await picture(page, "above-paused-phone");
});
