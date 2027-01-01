import { randomUUID } from "node:crypto";
import { expect, test, type APIRequestContext, type APIResponse } from "@playwright/test";

async function json<T = Record<string, any>>(response: APIResponse): Promise<T> {
  expect(response.ok(), `${response.status()}: ${await response.text()}`).toBe(true);
  return response.json();
}

// A run whose process simply exits with an error has ended: nothing is left
// in flight to reconcile, and running the same thing again by itself would
// fail the same way. The task settles as failed with Retry at once. The red:
// six automatic attempts, then the hourly back-off with no Retry.
async function failingWork(api: APIRequestContext, kind: "task" | "chat") {
  const company = await json(await api.post("/api/companies", { data: { name: `Definite failure ${randomUUID()}` } }));
  const agent = await json(await api.post(`/api/companies/${company.id}/agents`, { data: {
    name: "Failing worker", role: "engineer", adapterType: "process", adapterConfig: { command: "/usr/bin/false" },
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
  const interruption = async () => (await json(await api.get(`/api/issues/${task.id}`))).interruption ?? null;
  return { company, agent, task, runs, interruption };
}

/** Failed with Retry, nothing pending, every run finished: the take's settled stage. */
async function settled(runs: () => Promise<Array<Record<string, any>>>, interruption: () => Promise<Record<string, any> | null>) {
  const [list, shown] = await Promise.all([runs(), interruption()]);
  return { runs: list.length, live: list.filter(run => !["failed", "succeeded", "cancelled", "timed_out"].includes(run.status)).length,
    state: shown?.state ?? null, canRetry: shown?.canRetry ?? null, nextRetryAt: shown?.nextRetryAt ?? null,
    retryScheduledReason: shown?.retryScheduledReason ?? null };
}

for (const kind of ["task", "chat"] as const) {
  test(`a ${kind} whose run exits with an error settles as failed with Retry, and Retry runs it again`, async ({ page }) => {
    test.setTimeout(240_000);
    const api = page.request;
    const { company, agent, task, runs, interruption } = await failingWork(api, kind);
    const failedWithRetry = { live: 0, state: "failed", canRetry: true, nextRetryAt: null, retryScheduledReason: null };
    await expect.poll(() => settled(runs, interruption), { timeout: 60_000, intervals: [1_000] })
      .toMatchObject({ ...failedWithRetry, runs: 1 });
    // The stage holds: Paperclip does not try again by itself (its automatic
    // attempts came about 15 s apart, so 30 s covers two of them).
    const stableUntil = Date.now() + 30_000;
    while (Date.now() < stableUntil) {
      expect(await settled(runs, interruption)).toMatchObject({ ...failedWithRetry, runs: 1 });
      await page.waitForTimeout(1_000);
    }
    const [failed] = await runs();
    expect(failed).toMatchObject({ status: "failed", errorCode: "adapter_failed", exitCode: 1 });

    // The page offers the Retry, and pressing it runs the work again once.
    await page.route("**/api/announcements/current", route => route.fulfill({ json: null }));
    await page.goto(`/${company.issuePrefix}/${kind === "chat" ? `chats/${agent.id}` : `issues/${task.identifier}`}`);
    const retry = page.getByRole("button", { name: "Retry", exact: true });
    await expect(retry).toBeEnabled({ timeout: 20_000 });
    // The line beside it keeps the person's words in view and does not send them to Retry.
    const line = page.getByRole("status", { name: "Task status" });
    await expect(line).toContainText(kind === "chat"
      ? "Your agent couldn’t go on here. What you’ve written is kept. One new message starts it again, for example “Go on”."
      : "This task paused after a problem on our side. What you’ve written is kept, and it usually goes on by itself; "
        + "that can take a while. If the page still shows no next try after 20 minutes, send one new message.");
    await expect(line).not.toContainText(/press Retry/i);
    await retry.click();
    await expect.poll(() => settled(runs, interruption), { timeout: 60_000, intervals: [1_000] })
      .toMatchObject({ ...failedWithRetry, runs: 2 });
    // A person's message also runs the work again, once.
    await json(await api.post(`/api/issues/${task.id}/comments`, { data: { body: "Please try once more.", clientRequestId: randomUUID() } }));
    await expect.poll(() => settled(runs, interruption), { timeout: 60_000, intervals: [1_000] })
      .toMatchObject({ ...failedWithRetry, runs: 3 });
  });
}
