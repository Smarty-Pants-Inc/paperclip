import { randomUUID } from "node:crypto";
import fs from "node:fs";
import { expect, test, type APIResponse } from "@playwright/test";

async function json(response: APIResponse) {
  expect(response.ok(), String(response.status())).toBe(true);
  return response.json();
}

// The first task is idle when a run for the second task edits its title.
// Keep that run alive until the person has seen how their message is queued.
const worker = `
const fs = require("node:fs"), path = require("node:path");
const [target, release] = process.argv.slice(1);
if (fs.existsSync(target) && !fs.existsSync(release)) {
  const id = fs.readFileSync(target, "utf8");
  const env = process.env;
  fetch(env.PAPERCLIP_API_URL + "/api/issues/" + id, {
    method: "PATCH",
    headers: { authorization: "Bearer " + env.PAPERCLIP_API_KEY, "x-paperclip-run-id": env.PAPERCLIP_RUN_ID, "content-type": "application/json" },
    body: JSON.stringify({ title: "Review the revised schedule" }),
  }).then(response => {
    if (!response.ok) throw Error(String(response.status));
    const watcher = fs.watch(path.dirname(release), check);
    function check() { if (fs.existsSync(release)) watcher.close(); }
    check();
  });
}
`;

for (const [form, width] of [["desktop", 1280], ["phone", 390]] as const) {
  test(`a message waiting for a run on another task does not need Retry (${form})`, async ({ page, request }, testInfo) => {
    await page.setViewportSize({ width, height: 844 });
    const target = testInfo.outputPath("target");
    const release = testInfo.outputPath("release");
    const company = await json(await request.post("/api/companies", { data: { name: `Schedule ${randomUUID()}` } }));
    const agent = await json(await request.post(`/api/companies/${company.id}/agents`, { data: {
      name: "Planner", role: "engineer", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", worker, target, release] },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } },
    } }));
    const create = async (title: string) => json(await request.post(`/api/companies/${company.id}/issues`, {
      data: { title, status: "todo", assigneeAgentId: agent.id },
    }));
    const task = await create("Review the schedule");
    const read = async () => json(await request.get(`/api/issues/${task.id}`));
    const latest = async () => (await json(await request.get(`/api/companies/${company.id}/heartbeat-runs?limit=1`)))[0];
    await expect.poll(read).toMatchObject({ status: "in_progress", executionRunId: null, checkoutRunId: null,
      interruption: { observedRunStatus: "succeeded", state: "resolved" } });
    fs.mkdirSync(testInfo.outputDir, { recursive: true });
    fs.writeFileSync(target, task.id);
    try {
      const other = await create("Update the schedule");
      await expect.poll(async () => (await read()).title).toBe("Review the revised schedule");
      const holder = await latest();
      expect(holder).toMatchObject({ status: "running", contextSnapshot: { issueId: other.id } });
      expect((await read()).executionRunId).toBe(holder.id);

      await page.goto(`/${company.issuePrefix}/issues/${task.identifier}`);
      const composer = page.getByTestId("task-chat-composer-input").last();
      await composer.locator('[contenteditable="true"],textarea').first().fill("Please check Friday.");
      await page.getByTestId("task-chat-composer-send").last().click();
      // The old response was briefly "working" without a reason, then "failed" after ten seconds.
      await expect.poll(async () => {
        const { interruption } = await read();
        return Boolean(interruption?.retryWait || interruption?.state === "failed");
      }, { timeout: 20_000 }).toBe(true);
      await page.reload();
      await expect(page.getByText("Please check Friday.", { exact: true }).first()).toBeVisible();
      await expect(page.getByText(/waiting.*another task/i).first()).toBeVisible();
      await expect(page.getByRole("button", { name: "Retry", exact: true })).toHaveCount(0);
      await expect(page.getByText(/paused after a problem/i)).toHaveCount(0);
      const waiting = await read();
      expect(waiting).toMatchObject({ executionRunId: holder.id,
        interruption: { state: "working", canRetry: false, observedRunStatus: "succeeded" } });
      await page.screenshot({ path: testInfo.outputPath(`waiting-${form}.png`) });

      // The lock can clear before the message gets its own turn. A handoff is not a failure either.
      fs.writeFileSync(release, "");
      await expect.poll(async () => (await read()).executionRunId).not.toBe(holder.id);
      const { interruption } = await read();
      if (interruption.intentId === waiting.interruption.intentId && interruption.observedRunId === waiting.interruption.observedRunId) {
        expect(interruption).toMatchObject({ state: "working", canRetry: false, retryWait: { reason: "message_dispatch" } });
      }
    } finally {
      if (!fs.existsSync(release)) fs.writeFileSync(release, "");
    }
  });
}
