import { randomUUID } from "node:crypto";
import { expect, test, type APIRequestContext, type APIResponse } from "@playwright/test";

async function json<T = Record<string, any>>(response: APIResponse): Promise<T> {
  expect(response.ok(), `${response.status()}: ${await response.text()}`).toBe(true);
  return response.json();
}

const CLOCK_ADVANCE_MS = 15_000;
const MAX_CLOCK_ADVANCES = 24;
const HOURLY_BACKOFF_BOUND_MS = 30_000;
const CLOCK_URL = process.env.PAPERCLIP_E2E_CLOCK_URL
  ?? `http://127.0.0.1:${process.env.PAPERCLIP_E2E_CLOCK_PORT ?? 3200}`;

async function advanceServerClock(api: APIRequestContext, ms: number) {
  const body = await json<{ now?: unknown }>(await api.post(`${CLOCK_URL}/advance`, { data: { ms } }));
  expect(typeof body.now, "server clock /advance returns its new now").toBe("number");
}

// a task whose process agent keeps failing goes into
// the hourly recovery back-off. The back-off paces the system's own attempts;
// a person's message or Retry must still start a run now.
async function inHourlyBackoff(api: APIRequestContext, kind: "task" | "chat") {
  const company = await json(await api.post("/api/companies", { data: { name: `Hourly backoff ${randomUUID()}` } }));
  // Not a model adapter: every run is killed by a signal, so its outcome stays
  // uncertain and recovery keeps retrying it into the hourly back-off.
  const agent = await json(await api.post(`/api/companies/${company.id}/agents`, { data: {
    name: "Failing worker", role: "engineer", adapterType: "process",
    adapterConfig: { command: "/bin/sh", args: ["-c", "kill -KILL $$"] },
    runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } },
  } }));
  const task = kind === "chat"
    ? await json(await api.post(`/api/companies/${company.id}/chats/${agent.id}`, { data: {} }))
    : await json(await api.post(`/api/companies/${company.id}/issues`, { data: {
      title: "Keep going", description: "Please continue the saved work.", status: "todo", assigneeAgentId: agent.id,
    } }));
  if (kind === "chat") await json(await api.post(`/api/issues/${task.id}/comments`, { data: { body: "Please start the work.", clientRequestId: randomUUID() } }));
  const runs = async () => (await json<Array<Record<string, any>>>(await api.get(`/api/companies/${company.id}/heartbeat-runs?limit=100`)))
    .filter(run => run.agentId === agent.id);
  let advances = 0;
  let stableRunKey = "";
  let stablePolls = 0;
  await expect.poll(async () => {
    const reason = (await json(await api.get(`/api/issues/${task.id}`))).interruption?.retryScheduledReason ?? null;
    if (reason === "hourly_backoff") return reason;
    const currentRuns = await runs();
    const active = currentRuns.some(run => ["queued", "running", "scheduled_retry"].includes(run.status));
    if (currentRuns.length > 0 && !active) {
      const runKey = currentRuns.map(run => `${run.id}:${run.status}`).sort().join(",");
      if (runKey === stableRunKey) stablePolls += 1;
      else {
        stableRunKey = runKey;
        stablePolls = 0;
      }
      if (stablePolls >= 1 && advances < MAX_CLOCK_ADVANCES) {
        await advanceServerClock(api, CLOCK_ADVANCE_MS);
        advances += 1;
        stablePolls = 0;
      }
    }
    return reason;
  }, { timeout: HOURLY_BACKOFF_BOUND_MS, intervals: [250] }).toBe("hourly_backoff");
  return { company, agent, task, runs };
}

for (const kind of ["task", "chat"] as const) {
  test(`a person's message to a ${kind} in the hourly back-off starts a run at once`, async ({ page }) => {
    test.setTimeout(330_000);
    const api = page.request;
    const { company, agent, task, runs } = await inHourlyBackoff(api, kind);
    // The back-off is Paperclip's own pacing: the page shows its countdown and no Retry.
    expect((await json(await api.get(`/api/issues/${task.id}`))).interruption).toMatchObject({
      state: "retry_scheduled", retryScheduledReason: "hourly_backoff", canRetry: false });
    await page.route("**/api/announcements/current", route => route.fulfill({ json: null }));
    await page.goto(`/${company.issuePrefix}/${kind === "chat" ? `chats/${agent.id}` : `issues/${task.identifier}`}`);
    await expect(page.getByText(/Trying again in \d+m/).first()).toBeVisible({ timeout: 20_000 });
    const before = (await runs()).map(run => run.id);
    const sentAt = Date.now();
    await json(await api.post(`/api/issues/${task.id}/comments`, { data: { body: "Please try again now.", clientRequestId: randomUUID() } }));
    await expect.poll(async () => (await runs()).filter(run => !before.includes(run.id)).length,
      { timeout: 10_000, intervals: [250], message: "a run started for the person's message" }).toBeGreaterThan(0);
    console.log(`${kind}: person message to new run: ${Date.now() - sentAt} ms`);
  });
}

test("a person's own Retry through the API during the hourly back-off starts a run at once", async ({ page }) => {
  test.setTimeout(330_000);
  const api = page.request;
  const { task, runs } = await inHourlyBackoff(api, "task");
  const interruption = (await json(await api.get(`/api/issues/${task.id}`))).interruption;
  const before = (await runs()).map(run => run.id);
  const sentAt = Date.now();
  await json(await api.post(`/api/issues/${task.id}/retry`, { data: {
    idempotencyKey: randomUUID(), observedRunId: interruption.observedRunId } }));
  await expect.poll(async () => (await runs()).filter(run => !before.includes(run.id)).length,
    { timeout: 10_000, intervals: [250], message: "a run started for the person's Retry" }).toBeGreaterThan(0);
  console.log(`task: person Retry to new run: ${Date.now() - sentAt} ms`);
});
