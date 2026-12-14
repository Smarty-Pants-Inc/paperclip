import { randomUUID } from "node:crypto";
import { expect, test, type APIRequestContext, type APIResponse } from "@playwright/test";

async function json<T = Record<string, any>>(response: APIResponse): Promise<T> {
  expect(response.ok(), `${response.status()}: ${await response.text()}`).toBe(true);
  return response.json();
}

// a task whose process agent keeps failing goes into
// the hourly recovery back-off. The back-off paces the system's own attempts;
// a person's message or Retry must still start a run now.
async function taskInHourlyBackoff(api: APIRequestContext) {
  const company = await json(await api.post("/api/companies", { data: { name: `Hourly backoff ${randomUUID()}` } }));
  // Not a model adapter: every run fails at once, as in the recorded take.
  const agent = await json(await api.post(`/api/companies/${company.id}/agents`, { data: {
    name: "Failing worker", role: "engineer", adapterType: "process", adapterConfig: { command: "/usr/bin/false" },
    runtimeConfig: { heartbeat: { enabled: false } },
  } }));
  const task = await json(await api.post(`/api/companies/${company.id}/issues`, { data: {
    title: "Keep going", description: "Please continue the saved work.", status: "todo", assigneeAgentId: agent.id,
  } }));
  await expect.poll(async () => (await json(await api.get(`/api/issues/${task.id}`))).interruption?.retryScheduledReason ?? null,
    { timeout: 240_000, intervals: [2_000] }).toBe("hourly_backoff");
  const runs = async () => (await json<Array<Record<string, any>>>(await api.get(`/api/companies/${company.id}/heartbeat-runs?limit=100`)))
    .filter(run => run.agentId === agent.id);
  return { company, agent, task, runs };
}



test("a person's message during the hourly back-off starts a run now", async ({ page }) => {
  test.setTimeout(330_000);
  const api = page.request;
  const { task, runs } = await taskInHourlyBackoff(api);
  const before = (await runs()).map(run => run.id);
  const sentAt = Date.now();
  await json(await api.post(`/api/issues/${task.id}/comments`, { data: { body: "Please try again now." } }));
  await expect.poll(async () => (await runs()).filter(run => !before.includes(run.id)).length,
    { timeout: 120_000, message: "a run started for the person's message" }).toBeGreaterThan(0);
  console.log(`person message to new run: ${Date.now() - sentAt} ms`);
});

test("the task offers Retry during the hourly back-off, and Retry starts a run now", async ({ page }) => {
  test.setTimeout(330_000);
  const api = page.request;
  const { company, task, runs } = await taskInHourlyBackoff(api);
  const interruption = (await json(await api.get(`/api/issues/${task.id}`))).interruption;
  expect(interruption).toMatchObject({ state: "retry_scheduled", retryScheduledReason: "hourly_backoff", canRetry: true });
  // The person sees the countdown and an enabled Retry on the task page.
  await page.route("**/api/announcements/current", route => route.fulfill({ json: null }));
  await page.goto(`/${company.issuePrefix}/issues/${task.identifier}`);
  await expect(page.getByText(/Trying again in \d+m/).first()).toBeVisible({ timeout: 20_000 });
  await expect(page.getByRole("button", { name: "Retry", exact: true }).first()).toBeEnabled();
  const before = (await runs()).map(run => run.id);
  const retriedAt = Date.now();
  await json(await api.post(`/api/issues/${task.id}/retry`, { data: { idempotencyKey: randomUUID(), observedRunId: interruption.observedRunId ?? null } }));
  await expect.poll(async () => (await runs()).filter(run => !before.includes(run.id)).length,
    { timeout: 120_000, message: "a run started for the Retry" }).toBeGreaterThan(0);
  console.log(`Retry to new run: ${Date.now() - retriedAt} ms`);
});
